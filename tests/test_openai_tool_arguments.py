import asyncio
import json
from typing import Any

import httpx2
import pytest
from openai import AsyncOpenAI

from core.errors import AgentException
from harness.adapters.models.openai_client import OpenAIClient, _OpenAIResponsesAdapter
from harness.app.ports import ModelEventKind, ModelOutputLimitError, ModelToolArgumentsError


def _tool_item(
    arguments: Any,
    *,
    call_id: str = "call-1",
    status: str = "completed",
) -> dict[str, Any]:
    item = {
        "type": "function_call",
        "call_id": call_id,
        "name": "upsert_elements",
        "status": status,
    }
    if arguments is not None:
        item["arguments"] = arguments
    return item


def _feed_tool_fragments(adapter: _OpenAIResponsesAdapter, fragments: list[str]) -> None:
    added = {
        "type": "response.output_item.added",
        "output_index": 0,
        "item": _tool_item("", status="in_progress"),
    }
    assert adapter.adapt(added)[0].kind is ModelEventKind.BLOCK_START
    for fragment in fragments:
        delta = {
            "type": "response.function_call_arguments.delta",
            "output_index": 0,
            "delta": fragment,
        }
        assert adapter.adapt(delta) == []


@pytest.mark.parametrize(
    ("terminal_arguments", "expected", "previous_arguments"),
    [
        (None, {"source": "delta"}, ['{"source":', '"delta"}']),
        ('{"source":"terminal"}', {"source": "terminal"}, ["{"]),
        ("{}", {}, []),
    ],
)
def test_responses_tool_arguments_keep_completed_and_delta_sources_separate(
    terminal_arguments: str | None,
    expected: dict[str, Any],
    previous_arguments: list[str],
) -> None:
    adapter = _OpenAIResponsesAdapter()
    _feed_tool_fragments(adapter, previous_arguments)
    terminal = {
        "type": "response.completed",
        "response": {"output": [_tool_item(terminal_arguments)]},
    }

    events = adapter.adapt(terminal)

    assert len(events) == 1
    assert events[0].kind is ModelEventKind.TOOL_USE
    assert events[0].tool is not None
    assert events[0].tool.input == expected
    result = adapter.finalize()[0].result
    assert result is not None
    assert result.tool_calls[0].arguments == expected


def test_responses_accepts_explicit_empty_arguments_for_declared_parameterless_tool() -> None:
    adapter = _OpenAIResponsesAdapter(no_argument_tools=frozenset({"upsert_elements"}))
    terminal = {"type": "response.completed", "response": {"output": [_tool_item("")]}}

    events = adapter.adapt(terminal)

    assert events[-1].tool is not None
    assert events[-1].tool.input == {}


def test_responses_accepts_terminal_object_arguments_from_compatible_endpoint() -> None:
    adapter = _OpenAIResponsesAdapter()
    terminal = {
        "type": "response.completed",
        "response": {
            "output": [
                _tool_item(
                    {"kind": "objects", "options": {"enabled": True}},
                )
            ]
        },
    }

    events = adapter.adapt(terminal)

    assert events[-1].tool is not None
    assert events[-1].tool.input == {
        "kind": "objects",
        "options": {"enabled": True},
    }


def test_responses_copies_terminal_object_arguments() -> None:
    arguments = {"items": [{"name": "before"}]}
    adapter = _OpenAIResponsesAdapter()
    terminal = {
        "type": "response.completed",
        "response": {"output": [_tool_item(arguments)]},
    }

    events = adapter.adapt(terminal)
    arguments["items"][0]["name"] = "after"

    assert events[-1].tool is not None
    assert events[-1].tool.input == {"items": [{"name": "before"}]}


@pytest.mark.parametrize("arguments", [["item"], 42, None])
def test_responses_rejects_non_object_terminal_arguments(arguments: Any) -> None:
    adapter = _OpenAIResponsesAdapter()
    terminal_item = _tool_item(arguments)
    if arguments is None:
        terminal_item["arguments"] = None
    terminal = {"type": "response.completed", "response": {"output": [terminal_item]}}

    with pytest.raises(ModelToolArgumentsError) as captured:
        adapter.adapt(terminal)

    assert captured.value.arguments_source == "response.completed"
    assert captured.value.argument_type == type(arguments).__name__


@pytest.mark.parametrize("arguments", [{"value": float("nan")}, {"value": float("inf")}])
def test_responses_rejects_non_finite_values_in_terminal_object_arguments(
    arguments: dict[str, Any],
) -> None:
    adapter = _OpenAIResponsesAdapter()
    terminal = {
        "type": "response.completed",
        "response": {"output": [_tool_item(arguments)]},
    }

    with pytest.raises(ModelToolArgumentsError) as captured:
        adapter.adapt(terminal)

    assert captured.value.arguments_source == "response.completed"
    assert captured.value.argument_type == "dict"


def test_responses_rejects_empty_arguments_for_tool_with_parameters() -> None:
    adapter = _OpenAIResponsesAdapter()
    terminal = {"type": "response.completed", "response": {"output": [_tool_item("")]}}

    with pytest.raises(ModelToolArgumentsError):
        adapter.adapt(terminal)


def test_responses_never_replaces_existing_arguments_with_empty_compatibility_value() -> None:
    adapter = _OpenAIResponsesAdapter(no_argument_tools=frozenset({"upsert_elements"}))
    _feed_tool_fragments(adapter, ['{"value":1}'])
    terminal = {"type": "response.completed", "response": {"output": [_tool_item("")]}}

    with pytest.raises(ModelToolArgumentsError):
        adapter.adapt(terminal)


def test_responses_uses_done_arguments_when_completed_omits_arguments() -> None:
    adapter = _OpenAIResponsesAdapter()
    _feed_tool_fragments(adapter, ["{"])
    arguments_done = {
        "type": "response.function_call_arguments.done",
        "output_index": 0,
        "arguments": '{"source":"arguments.done"}',
    }
    adapter.adapt(arguments_done)
    item_done = {
        "type": "response.output_item.done",
        "output_index": 0,
        "item": _tool_item('{"source":"item.done"}'),
    }
    adapter.adapt(item_done)
    completed = {"type": "response.completed", "response": {"output": [_tool_item(None)]}}

    events = adapter.adapt(completed)

    assert events[0].tool is not None
    assert events[0].tool.input == {"source": "item.done"}


@pytest.mark.parametrize(
    "arguments",
    ['{"text":"secret-value"', "[]", "null", '"scalar"', "", '{"x":NaN}', '{"x":1e999}'],
)
def test_responses_rejects_invalid_authoritative_arguments_even_with_valid_deltas(
    arguments: str,
) -> None:
    adapter = _OpenAIResponsesAdapter()
    _feed_tool_fragments(adapter, ["{}"])
    terminal = {"type": "response.completed", "response": {"output": [_tool_item(arguments)]}}

    with pytest.raises(ModelToolArgumentsError) as captured:
        adapter.adapt(terminal)

    error = captured.value
    assert error.tool_call_id == "call-1"
    assert error.tool_name == "upsert_elements"
    assert error.arguments_source == "response.completed"
    assert error.argument_length == len(arguments)
    assert "secret-value" not in str(error)
    if isinstance(error.__cause__, json.JSONDecodeError):
        assert error.error_position == error.__cause__.pos
    else:
        assert error.error_position is None
    assert adapter.finalize() == []


def test_responses_rejects_missing_arguments_before_emitting_sibling_calls() -> None:
    adapter = _OpenAIResponsesAdapter()
    terminal = {
        "type": "response.completed",
        "response": {"output": [_tool_item("{}"), _tool_item(None, call_id="call-2")]},
    }

    with pytest.raises(ModelToolArgumentsError) as captured:
        adapter.adapt(terminal)

    assert captured.value.tool_call_id == "call-2"
    assert captured.value.arguments_source == "missing"
    assert adapter.finalize() == []


def test_responses_rejects_malformed_delta_when_no_complete_source_is_available() -> None:
    adapter = _OpenAIResponsesAdapter()
    _feed_tool_fragments(adapter, ["{}"])
    malformed_delta = {
        "type": "response.function_call_arguments.delta",
        "output_index": 0,
        "delta": [],
    }
    adapter.adapt(malformed_delta)
    terminal = {"type": "response.completed", "response": {"output": [_tool_item(None)]}}

    with pytest.raises(ModelToolArgumentsError) as captured:
        adapter.adapt(terminal)

    assert captured.value.arguments_source == "response.function_call_arguments.delta"


@pytest.mark.parametrize("send_null", [False, True])
def test_responses_http_stream_distinguishes_absent_and_null_terminal_arguments(
    send_null: bool,
) -> None:
    async def run() -> None:
        item_added = {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": _tool_item("", status="in_progress"),
        }
        item_delta = {
            "type": "response.function_call_arguments.delta",
            "output_index": 0,
            "delta": "{}",
        }
        terminal_item = _tool_item(None)
        if send_null:
            terminal_item["arguments"] = None
        terminal = {"type": "response.completed", "response": {"output": [terminal_item]}}
        content = "".join(
            f"event: {event['type']}\ndata: {json.dumps(event)}\n\n"
            for event in (item_added, item_delta, terminal)
        )

        def upstream(_: httpx2.Request) -> httpx2.Response:
            headers = {"content-type": "text/event-stream"}
            return httpx2.Response(200, headers=headers, content=content)

        transport = httpx2.MockTransport(upstream)
        async with httpx2.AsyncClient(transport=transport) as http_client:
            async with AsyncOpenAI(api_key="test", http_client=http_client) as client:
                request = {"model": "test", "input": "测试", "stream": True}
                stream = OpenAIClient._stream_response(client, request)
                if send_null:
                    with pytest.raises(ModelToolArgumentsError) as captured:
                        _ = [event async for event in stream]
                    assert captured.value.arguments_source == "response.completed"
                    return
                emitted = [event async for event in stream]
                assert [event.kind for event in emitted] == [
                    ModelEventKind.BLOCK_START,
                    ModelEventKind.TOOL_USE,
                    ModelEventKind.TURN_RESULT,
                ]
                assert emitted[1].tool is not None
                assert emitted[1].tool.input == {}

    asyncio.run(run())


def test_length_limited_response_accepts_explicitly_completed_tool_arguments() -> None:
    adapter = _OpenAIResponsesAdapter()
    terminal = {
        "type": "response.incomplete",
        "response": {
            "output": [_tool_item("{}")],
            "incomplete_details": {"reason": "max_output_tokens"},
        },
    }

    events = adapter.adapt(terminal)

    assert events[-1].tool is not None
    assert events[-1].tool.input == {}


@pytest.mark.parametrize(
    ("reason", "message"),
    [("max_output_tokens", "长度上限"), ("content_filter", "内容过滤")],
)
def test_incomplete_responses_report_fatal_without_executing_tools(
    reason: str,
    message: str,
) -> None:
    adapter = _OpenAIResponsesAdapter()
    terminal = {
        "type": "response.incomplete",
        "response": {
            "output": [_tool_item("{}", status="incomplete")],
            "incomplete_details": {"reason": reason},
        },
    }

    expected_exception = AgentException if reason == "content_filter" else ModelOutputLimitError
    with pytest.raises(expected_exception, match=message):
        adapter.adapt(terminal)

    assert adapter.finalize() == []
