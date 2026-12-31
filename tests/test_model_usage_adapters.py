"""用本地 HTTP 响应驱动真实 SDK，验证计量和正常返回的结果互不影响。"""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import aclosing
from dataclasses import replace
from functools import partial
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import httpx2
import pytest
from openai import AsyncOpenAI
from pydantic import BaseModel, ValidationError

from core.event_bus import RunBus
from core.events import MAIN, EventType
from harness.adapters.models import anthropic_client, openai_client, usage
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.app.ports import (
    Effort,
    ModelCallError,
    ModelClient,
    ModelEventKind,
    ModelSettings,
    ModelTurnResult,
    ModelUsageContext,
)
from harness.domain.context import Context
from harness.domain.model_usage import ModelCall, ModelCallOwner
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler


class Answer(BaseModel):
    answer: int


_CONTEXT: Context[None] = Context(instruction=None, messages=())
_STRUCTURED = Context(instruction=None, messages=(), output_type=Answer)
_USAGE = {
    "input_tokens": 1_000,
    "cache_read_input_tokens": 800,
    "cache_creation_input_tokens": 200,
    "cache_creation": {"ephemeral_1h_input_tokens": 50, "ephemeral_5m_input_tokens": 150},
    "output_tokens": 1,
}
_MESSAGE: dict[str, Any] = {
    "id": "msg_id",
    "type": "message",
    "role": "assistant",
    "model": "actual-model",
    "usage": _USAGE,
    "content": [],
    "stop_reason": None,
}
_START = {"type": "message_start", "message": _MESSAGE}
_STOP = {"type": "message_stop"}
_TOOL = {"type": "tool_use", "id": "tool_id", "name": "emit_structured_output", "input": {}}


def _settings(calls: list[ModelCall], *, effort: Effort = Effort.FAST) -> ModelSettings:
    async def record(call: ModelCall) -> None:
        calls.append(call)

    owner = ModelCallOwner(workspace_id=uuid4(), user_id=uuid4(), scenario="agent", source="agent")
    tracking = ModelUsageContext(owner=owner, recorder=record)
    return ModelSettings(model_id="selected-model", usage=tracking, effort=effort)


class _Events(httpx.AsyncByteStream, httpx2.AsyncByteStream):
    def __init__(self, *events: dict[str, Any] | BaseException) -> None:
        self.events = events

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for event in self.events:
            if isinstance(event, BaseException):
                raise event
            yield f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode()


def _mock_sdk(
    monkeypatch: pytest.MonkeyPatch,
    provider: str,
    *responses: _Events | dict[str, Any] | BaseException,
) -> ModelClient:
    replies = iter(responses)

    def respond(request: httpx.Request | httpx2.Request) -> Any:
        response = httpx2.Response if isinstance(request, httpx2.Request) else httpx.Response
        reply = next(replies)
        if isinstance(reply, BaseException):
            raise reply
        headers = {"x-request-id": "openai-id", "request-id": "anthropic-id"}
        if isinstance(reply, _Events):
            headers["content-type"] = "text/event-stream"
            return response(200, headers=headers, stream=reply)
        return response(200, headers=headers, json=reply)

    options: dict[str, Any] = {
        "base_url": "https://model.invalid",
        "api_key": "fake",
        "max_retries": 0,
    }
    if provider == "openai":
        # 每轮生成会关闭自己的 SDK 客户端，显式纠错时需要新的 HTTP 客户端。
        def openai_sdk(**kwargs: Any) -> AsyncOpenAI:
            transport = httpx2.MockTransport(respond)
            openai_http = httpx2.AsyncClient(transport=transport)
            return AsyncOpenAI(http_client=openai_http, **kwargs)

        monkeypatch.setattr(openai_client, "AsyncOpenAI", openai_sdk)
        return OpenAIClient("default", **options)
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    client = partial(anthropic_client.AsyncAnthropic, http_client=http_client)
    monkeypatch.setattr(anthropic_client, "AsyncAnthropic", client)
    return AnthropicClient("default", **options)


async def _consume(client: ModelClient, settings: ModelSettings) -> ModelTurnResult | None:
    async with aclosing(client.stream(_CONTEXT, settings)) as stream:
        async for event in stream:
            if event.kind == ModelEventKind.TURN_RESULT:
                return event.result
    return None


def test_anthropic_merges_snapshots_even_when_window_reporting_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    last_delta = {
        "type": "message_delta",
        "delta": {"stop_reason": "end_turn"},
        "usage": {"output_tokens": 55, "untrusted": "private"},
    }
    events = _Events(
        _START,
        {"type": "message_delta", "delta": {}, "usage": {"output_tokens": 30}},
        last_delta,
        _STOP,
    )
    client = _mock_sdk(monkeypatch, "anthropic", events)
    calls: list[ModelCall] = []
    result = asyncio.run(_consume(client, _settings(calls)))
    assert result and result.usage and result.usage.output_tokens == 55
    (call,) = calls
    assert call.provider_request_id == "anthropic-id"
    assert (call.status, call.usage_status) == ("success", "complete")
    assert (call.input_tokens, call.output_tokens, call.total_tokens) == (2_000, 55, 2_055)
    assert call.uncached_input_tokens == 1_000
    assert call.provider_usage == {**_USAGE, "output_tokens": 55}


@pytest.mark.parametrize(
    ("fault", "status"),
    [(httpx.ReadTimeout("timeout"), "timeout"), (asyncio.CancelledError(), "cancelled")],
)
def test_anthropic_interruption_preserves_input(
    monkeypatch: pytest.MonkeyPatch, fault: BaseException, status: str
) -> None:
    client = _mock_sdk(monkeypatch, "anthropic", _Events(_START, fault))
    calls: list[ModelCall] = []
    with pytest.raises(type(fault)):
        asyncio.run(_consume(client, _settings(calls)))
    (call,) = calls
    assert (call.status, call.usage_status) == (status, "partial")
    assert call.total_tokens == call.input_tokens == 2_000
    assert call.output_tokens is None
    assert call.provider_usage == _USAGE


def test_stream_aclose_after_first_block_keeps_only_received_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = _Events(
        _START,
        {"type": "content_block_start", "index": 0, "content_block": _TOOL},
        RuntimeError("不应继续读流"),
    )
    client = _mock_sdk(monkeypatch, "anthropic", events)
    calls: list[ModelCall] = []

    async def consume_one() -> None:
        async with aclosing(client.stream(_CONTEXT, _settings(calls))) as stream:
            assert (await anext(stream)).kind == ModelEventKind.BLOCK_START

    asyncio.run(consume_one())
    (call,) = calls
    assert call.status == "cancelled"
    assert call.total_tokens == 2_000
    assert call.ttft_ms is not None
    assert call.first_text_ms is call.decode_duration_ms is None


def test_anthropic_structured_retry_is_a_second_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = {**_MESSAGE, "content": [_TOOL], "usage": {**_USAGE, "output_tokens": 55}}
    second = {**first, "content": [{**_TOOL, "input": {"answer": 42}}]}
    client = _mock_sdk(monkeypatch, "anthropic", first, second)
    calls: list[ModelCall] = []
    result = asyncio.run(client.complete_structured(_STRUCTURED, _settings(calls)))
    assert result.answer == 42
    failed, success = calls
    assert (failed.status, success.status) == ("failed", "success")
    assert failed.logical_call_id == success.logical_call_id
    assert (failed.attempt_no, success.attempt_no) == (1, 2)
    assert failed.id != success.id
    for call in calls:
        assert call.usage_status == "complete"
        assert call.total_tokens == 2_055
        assert not call.is_streaming
        assert call.ttft_ms is call.first_text_ms is call.decode_duration_ms is None


def test_anthropic_no_terminal_does_not_promote_partial_output_to_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = _Events(
        _START,
        {"type": "message_delta", "delta": {}, "usage": {"output_tokens": 30}},
        {"type": "message_delta", "delta": {}, "usage": {"output_tokens": -1}},
    )
    client = _mock_sdk(monkeypatch, "anthropic", events)
    calls: list[ModelCall] = []
    asyncio.run(_consume(client, _settings(calls)))
    (call,) = calls
    assert (call.status, call.usage_status) == ("unknown", "partial")
    assert call.output_tokens == 30 and call.total_tokens == 2_030


def test_anthropic_unknown_cache_preserves_known_partial_amount(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = {**_MESSAGE, "usage": {"input_tokens": 5, "cache_read_input_tokens": 12}}
    events = _Events(
        {"type": "message_start", "message": first},
        {"type": "message_delta", "delta": {}, "usage": {"output_tokens": 0}},
        _STOP,
    )
    client = _mock_sdk(monkeypatch, "anthropic", events)
    calls: list[ModelCall] = []
    asyncio.run(_consume(client, _settings(calls)))
    (call,) = calls
    assert call.usage_status == "partial"
    assert call.input_tokens is call.cache_creation_tokens is None
    assert call.cache_read_tokens == 12 and call.total_tokens == 17
    assert call.output_tokens == 0


@pytest.mark.parametrize(
    ("effort", "max_tokens"),
    [(Effort.HIGH, None), (Effort.FAST, 131072)],
)
def test_anthropic_structured_stream_observes_tool_deltas(
    monkeypatch: pytest.MonkeyPatch,
    effort: Effort,
    max_tokens: int | None,
) -> None:
    arguments = {
        "type": "content_block_delta",
        "index": 0,
        "delta": {"type": "input_json_delta", "partial_json": '{"answer":42}'},
    }
    last_delta = {
        "type": "message_delta",
        "delta": {"stop_reason": "tool_use"},
        "usage": {"output_tokens": 3},
    }
    events = _Events(
        _START,
        {"type": "content_block_start", "index": 0, "content_block": _TOOL},
        arguments,
        {"type": "content_block_stop", "index": 0},
        last_delta,
        _STOP,
    )
    client = _mock_sdk(monkeypatch, "anthropic", events)
    calls: list[ModelCall] = []
    settings = replace(_settings(calls, effort=effort), max_tokens=max_tokens)
    result = asyncio.run(client.complete_structured(_STRUCTURED, settings))
    assert result.answer == 42
    (call,) = calls
    assert call.is_streaming and call.total_tokens == 2_003
    assert call.ttft_ms is not None and call.first_text_ms is None
    assert call.provider_usage == {**_USAGE, "output_tokens": 3}


def test_openai_sse_uses_real_deltas_and_only_allowed_usage_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = {
        "input_tokens": 1_000,
        "input_tokens_details": {"cached_tokens": 700, "cache_write_tokens": 100},
        "output_tokens": 500,
        "output_tokens_details": {"reasoning_tokens": 150},
        "total_tokens": 1_500,
    }
    response = {"model": "actual-model", "usage": {**raw, "untrusted": "private"}, "output": []}
    events = _Events(
        {"type": "response.output_text.delta", "delta": ""},
        {"type": "response.reasoning_summary_text.delta", "delta": "private"},
        {"type": "response.output_text.delta", "delta": "hello"},
        {"type": "response.completed", "response": response},
        {"type": "response.completed", "response": response},
    )
    clock = iter((0, 2, 4, 10))
    monkeypatch.setattr(usage, "monotonic", lambda: next(clock))
    client = _mock_sdk(monkeypatch, "openai", events)
    calls: list[ModelCall] = []
    settings = _settings(calls)
    result = asyncio.run(_consume(client, settings))
    assert result is not None and result.text == "hello"
    (call,) = calls
    assert (call.status, call.usage_status) == ("success", "complete")
    assert (call.model, call.response_model) == ("selected-model", "actual-model")
    assert call.provider_request_id == "openai-id"
    assert call.provider_usage == raw
    assert (call.input_tokens, call.uncached_input_tokens) == (1_000, 200)
    assert (call.cache_read_tokens, call.cache_creation_tokens) == (700, 100)
    assert (call.output_tokens, call.reasoning_tokens, call.total_tokens) == (500, 150, 1_500)
    assert (call.duration_ms, call.ttft_ms, call.first_text_ms) == (10_000, 2_000, 4_000)
    assert call.decode_duration_ms == 8_000


def test_openai_reasoning_reaches_output_limit_before_first_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """终局可正常交付且用量齐全，达到上限前只有推理时不能计入首字样本。"""
    raw = {
        "input_tokens": 45,
        "input_tokens_details": {"cached_tokens": 0},
        "output_tokens": 64,
        "output_tokens_details": {"reasoning_tokens": 64},
        "total_tokens": 109,
    }
    response = {
        "incomplete_details": {"reason": "max_output_tokens"},
        "usage": raw,
        "output": [],
    }
    events = _Events(
        {"type": "response.reasoning_summary_text.delta", "delta": "thinking"},
        {"type": "response.incomplete", "response": response},
    )
    client = _mock_sdk(monkeypatch, "openai", events)
    calls: list[ModelCall] = []
    result = asyncio.run(_consume(client, _settings(calls)))
    assert result is not None and not result.text
    (call,) = calls
    assert (call.status, call.usage_status, call.stop_reason) == ("success", "complete", "length")
    assert call.provider_usage == raw
    assert call.output_tokens == call.reasoning_tokens == 64
    assert call.total_tokens == call.reported_total_tokens == 109
    assert call.ttft_ms is not None and call.first_text_ms is None


def test_openai_terminal_text_and_contradictory_cache_are_not_observations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    message = {"type": "message", "content": [{"type": "output_text", "text": "final"}]}
    raw = {
        "input_tokens": 10,
        "input_tokens_details": {"cached_tokens": 20},
        "output_tokens": 2,
        "output_tokens_details": {"reasoning_tokens": 3},
    }
    events = _Events(
        {"type": "response.created", "response": {"model": "actual-model"}},
        {"type": "response.incomplete", "response": {"usage": raw, "output": [message]}},
    )
    client = _mock_sdk(monkeypatch, "openai", events)
    calls: list[ModelCall] = []
    result = asyncio.run(_consume(client, _settings(calls)))
    assert result is not None and result.text == "final"
    (call,) = calls
    assert call.response_model == "actual-model"
    assert call.ttft_ms is call.first_text_ms is call.decode_duration_ms is None
    assert call.cache_read_tokens is call.uncached_input_tokens is call.reasoning_tokens is None
    assert call.total_tokens == 12 and call.provider_usage == raw


def test_openai_failed_tool_validation_keeps_completed_usage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tool = {"type": "function_call", "name": "tool", "call_id": "c", "arguments": "{"}
    raw = {"input_tokens": 12, "output_tokens": 3}
    events = _Events(
        {"type": "response.completed", "response": {"usage": raw, "output": [tool]}},
    )
    client = _mock_sdk(monkeypatch, "openai", events)
    calls: list[ModelCall] = []
    settings = _settings(calls)
    assert settings.usage
    logical_id = uuid4()
    retry = replace(settings.usage, logical_call_id=logical_id, attempt_no=2)
    with pytest.raises(ModelCallError):
        asyncio.run(_consume(client, replace(settings, usage=retry)))
    (call,) = calls
    assert call.id != logical_id and call.logical_call_id == logical_id and call.attempt_no == 2
    assert call.status == "failed" and call.usage_status == "complete"
    assert call.total_tokens == 15 and call.provider_usage == raw


def test_openai_aclose_while_delivering_parsed_terminal_keeps_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    message = {"type": "message", "content": [{"type": "output_text", "text": "final"}]}
    raw = {"input_tokens": 30, "output_tokens": 5}
    response = {"usage": raw, "output": [message]}
    events = _Events({"type": "response.completed", "response": response})
    client = _mock_sdk(monkeypatch, "openai", events)
    calls: list[ModelCall] = []

    async def close_during_delivery() -> None:
        async with aclosing(client.stream(_CONTEXT, _settings(calls))) as stream:
            assert (await anext(stream)).kind == ModelEventKind.BLOCK_START

    asyncio.run(close_during_delivery())
    (call,) = calls
    assert (call.status, call.stop_reason, call.total_tokens) == ("success", "stop", 35)
    assert call.ttft_ms is call.first_text_ms is None


def test_agent_step_retry_records_attempts_once_before_deferred_replay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tool = {"type": "function_call", "name": "tool", "call_id": "c", "arguments": "{"}
    first = {"usage": {"input_tokens": 1_000, "output_tokens": 55}, "output": [tool]}
    second = {"usage": {"input_tokens": 1_100, "output_tokens": 60}, "output": []}
    invalid = _Events({"type": "response.completed", "response": first})
    valid = _Events(
        {"type": "response.output_text.delta", "delta": "answer"},
        {"type": "response.completed", "response": second},
    )
    client = _mock_sdk(monkeypatch, "openai", invalid, valid)
    calls: list[ModelCall] = []
    session_id, turn_id = uuid4(), uuid4()
    settings = _settings(calls).for_usage("agent", session_id=session_id, turn_id=turn_id)
    bus = AsyncMock(spec=RunBus)
    bus.model_attempt_watermark.return_value = 0
    assembler = TurnEventAssembler(MAIN, session_id, turn_id=turn_id)
    step = AgentStep(client, assembler, bus.emit, retry_bus=bus, turn_id=turn_id)
    step.defer_answer = True

    async def generate_and_publish() -> None:
        candidate = await step.run(_CONTEXT, settings)
        bus.emit.assert_not_awaited()
        assert candidate.text == "answer"
        failed, success = calls
        assert (failed.status, success.status) == ("failed", "success")
        assert failed.logical_call_id == success.logical_call_id and failed.id != success.id
        assert (failed.attempt_no, success.attempt_no) == (1, 2)
        assert (failed.total_tokens, success.total_tokens) == (1_055, 1_160)
        assert all(call.session_id == session_id and call.turn_id == turn_id for call in calls)
        published = await step.publish_answer()
        assert published == candidate
        assert calls == [failed, success]
        events = [entry.args[0].type for entry in bus.emit.await_args_list]
        assert events == [EventType.BLOCK_START, EventType.TEXT_DELTA, EventType.BLOCK_STOP]

    asyncio.run(generate_and_publish())


@pytest.mark.parametrize(
    ("counts", "usage_status", "total"),
    [
        (None, "missing", None),
        ({"total_tokens": 51}, "partial", 51),
        ({"input_tokens": 50, "output_tokens": 0}, "complete", 50),
    ],
)
def test_openai_failed_response_keeps_usage_before_adapter_raises(
    monkeypatch: pytest.MonkeyPatch,
    counts: dict[str, int] | None,
    usage_status: str,
    total: int | None,
) -> None:
    response = {"usage": counts, "error": {"message": "upstream failure"}}
    events = _Events({"type": "response.failed", "response": response})
    client = _mock_sdk(monkeypatch, "openai", events)
    calls: list[ModelCall] = []
    with pytest.raises(ModelCallError):
        asyncio.run(_consume(client, _settings(calls)))
    (call,) = calls
    assert call.status == "failed"
    assert call.usage_status == usage_status
    assert call.total_tokens == total
    assert call.provider_usage == counts
    assert call.cache_read_tokens is None


@pytest.mark.parametrize(
    ("reason", "content", "error"),
    [
        ("stop", '{"answer": 42}', None),
        ("length", '{"answer":', ModelCallError),
        ("content_filter", "", ModelCallError),
        ("stop", '{"wrong": "private"}', ValidationError),
    ],
)
def test_openai_chat_structured_preserves_usage_even_when_sdk_rejects_output(
    monkeypatch: pytest.MonkeyPatch,
    reason: str,
    content: str,
    error: type[Exception] | None,
) -> None:
    message = {"role": "assistant", "content": content}
    response = {
        "id": "not-an-http-id",
        "model": "actual-model",
        "object": "chat.completion",
        "created": 100,
        "choices": [{"index": 0, "message": message, "finish_reason": reason}],
        "usage": {
            "prompt_tokens": 35,
            "prompt_tokens_details": {"cached_tokens": 0},
            "completion_tokens": 6,
            "completion_tokens_details": {"reasoning_tokens": 2},
            "total_tokens": 41,
        },
    }
    client = _mock_sdk(monkeypatch, "openai", response)
    calls: list[ModelCall] = []
    request = client.complete_structured(_STRUCTURED, _settings(calls))
    if error is None:
        assert asyncio.run(request).answer == 42
    else:
        with pytest.raises(error):
            asyncio.run(request)
    (call,) = calls
    assert call.status == ("success" if error is None else "failed")
    assert call.usage_status == "complete"
    assert (call.cache_read_tokens, call.input_tokens, call.uncached_input_tokens) == (0, 35, 35)
    assert (call.output_tokens, call.reasoning_tokens, call.total_tokens) == (6, 2, 41)
    assert call.ttft_ms is call.first_text_ms is call.decode_duration_ms is None
    assert call.provider_request_id == "openai-id"
    assert call.response_model == "actual-model" and call.stop_reason == reason
    assert call.provider_usage == response["usage"]


def test_recorder_failure_does_not_repeat_request_or_expose_message(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    diagnostic = "private diagnostic"

    async def unavailable(call: ModelCall) -> None:
        raise RuntimeError(diagnostic)

    events = _Events({"type": "response.completed", "response": {"output": []}})
    client = _mock_sdk(monkeypatch, "openai", events)
    settings = _settings([])
    assert settings.usage is not None
    settings = replace(settings, usage=replace(settings.usage, recorder=unavailable))
    result = asyncio.run(_consume(client, settings))
    assert result is not None
    assert "记录模型用量失败" in caplog.text
    assert diagnostic not in caplog.text
