"""模型选项贯穿会话、子代理、记忆任务和出站参数。"""
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from pydantic import BaseModel, ValidationError

from core.errors import AgentException
from harness.adapters.models import anthropic_client as anthropic_module
from harness.adapters.models import openai_client as openai_module
from harness.adapters.models import resolver as resolver_module
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.adapters.models.resolver import DatabaseModelResolver
from harness.app.ports import (
    Effort,
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
)
from harness.domain.prompts.lead import TURBO_PROMPT
from harness.domain.roles.subagent import AgentType
from model_service.actions import build_model
from model_service.models import ModelProviderRecord
from model_service.service import ModelService, ProviderEndpoint
from runtime.agent import AgentRuntime
from runtime.subagent import SubAgentRunner
from runtime.turn_config import TurnConfiguration
from session.schemas import SessionRenameRequest, SessionSendMessageRequest
from session.service import SessionService
from runtime.scripts.turn import complete_turn
from tests.fixtures.harness_factory import (
    loop_unit_of_work,
    make_agent_runtime,
    platform_tools,
    run_lead_loop,
)
from tests.fixtures.model_calls import structured, thinking_off, thinking_on
from tests.fixtures.run_sync_session import RunSyncSession, ScriptUnitOfWork

pytestmark = pytest.mark.anyio


def _provider(provider="openai", extra=None):
    return SimpleNamespace(
        provider_id="provider-a", provider=provider, extra_config=extra or {},
        model_name="model-a", api_key="test", base_url="https://example.test/v1",
    )


def _record(provider="openai", extra=None):
    """build_model 收端点值对象（读脚本交回的形状），由真实 ORM 实例投影而来；其余用例沿用 SimpleNamespace。"""
    return ProviderEndpoint.of(ModelProviderRecord(**vars(_provider(provider, extra))))


# 不解析工作区端点的用例：resolve 已打桩或走 .env，读入口不会被调用。
async def _NO_READ(*args: object, **kwargs: object) -> object:
    raise AssertionError("这里不读工作区模型配置")


def _db() -> SimpleNamespace:
    """同步会话服务的数据库替身：改写选项后 flush。"""
    return SimpleNamespace(flush=Mock())


def _session(**kwargs):
    return SimpleNamespace(
        id=1, workspace_id=2, user_id=3, workflow_id=None, extra={},
        model_provider_id=None, mode_slug="standard", thinking_effort="fast",
        **kwargs,
    )


def test_patch_distinguishes_default_reset_and_missing_options():
    assert SessionSendMessageRequest(content="继续").model_fields_set == {"content"}
    assert SessionRenameRequest(model_provider_id=None).model_dump(exclude_unset=True) == {
        "model_provider_id": None,
    }
    for invalid in ({}, {"mode_slug": None}, {"thinking_effort": None}):
        with pytest.raises(ValidationError):
            SessionRenameRequest(**invalid)


async def test_turbo_rejects_native_default_before_mutating_session(monkeypatch):
    select = Mock(return_value=_provider())
    monkeypatch.setattr(ModelService, "select_provider", select)
    db = _db()
    session = _session()
    with pytest.raises(AgentException, match="关闭思考"):
        SessionService(db).apply_model_options(
            session, 3, 2, {"mode_slug": "turbo", "model_provider_id": "provider-a"},
        )
    assert session.mode_slug == "standard" and session.model_provider_id is None
    assert session.extra == {}
    db.flush.assert_not_called()


async def test_turbo_locks_fast_and_keeps_explicit_provider(monkeypatch):
    monkeypatch.setattr(ModelService, "select_provider", Mock(
        return_value=_provider(extra={"fast_reasoning_effort": "none"}),
    ))
    session = _session()
    SessionService(_db()).apply_model_options(
        session, 3, 2, {"mode_slug": "turbo", "thinking_effort": "high",
                        "model_provider_id": "provider-a"},
    )
    assert session.thinking_effort == "fast" and session.mode_slug == "turbo"
    assert session.extra["model_provider_override"] is True


async def test_omitted_options_preserve_model_and_explicit_null_resets(monkeypatch):
    selected = Mock(return_value=_provider())
    monkeypatch.setattr(ModelService, "select_provider", selected)
    session = _session()
    session.model_provider_id = "old"
    session.extra = {"model_provider_override": True}
    service = SessionService(_db())
    service.apply_model_options(session, 3, 2, {})
    assert selected.call_args.args[2] == "old"
    service.apply_model_options(session, 3, 2, {"model_provider_id": None})
    assert selected.call_args.args[2] is None
    assert session.extra["model_provider_override"] is False


async def test_workflow_uses_role_and_rejects_turbo(monkeypatch):
    selected = Mock(return_value=_provider())
    monkeypatch.setattr(ModelService, "select_provider", selected)
    session = _session()
    session.workflow_id = 8
    service = SessionService(_db())
    service.apply_model_options(session, 3, 2, {})
    assert selected.call_args.args[3] == "workflow"
    with pytest.raises(AgentException, match="标准模式"):
        service.apply_model_options(session, 3, 2, {"mode_slug": "turbo"})


def _resolved(client=None, provider_record_id=None):
    return ResolvedModel(
        client=client or object(),
        settings=ModelSettings(model_id="model-a"),
        provider_record_id=provider_record_id,
    )


@pytest.mark.parametrize("scenario", ["agent", "subagent", "workflow"])
async def test_explicit_model_and_effort_propagate_to_all_scenarios(monkeypatch, scenario):
    resolve = AsyncMock(return_value=_resolved(provider_record_id="provider-a"))
    monkeypatch.setattr(DatabaseModelResolver, "resolve", resolve)
    session = _session()
    session.model_provider_id = "provider-a"
    session.thinking_effort = "high"
    session.extra = {"model_provider_override": True}
    await DatabaseModelResolver(_NO_READ).for_session(session, scenario)
    assert resolve.await_args.kwargs == {"provider_id": "provider-a", "effort": "high"}


async def test_nonexplicit_workflow_uses_its_role(monkeypatch):
    resolve = AsyncMock(return_value=_resolved(provider_record_id="provider-a"))
    monkeypatch.setattr(DatabaseModelResolver, "resolve", resolve)
    session = _session()
    session.model_provider_id = "provider-a"
    await DatabaseModelResolver(_NO_READ).for_session(session, "workflow")
    assert resolve.await_args.kwargs["provider_id"] is None


@pytest.mark.parametrize("scenario", ["memory_extractor", "memory_dream"])
async def test_legacy_memory_job_keeps_environment_endpoint(monkeypatch, scenario):
    legacy_client = SimpleNamespace(model="legacy-env-model")
    monkeypatch.setattr(resolver_module, "create_model_client", lambda **_: legacy_client)
    resolve = AsyncMock()
    monkeypatch.setattr(DatabaseModelResolver, "resolve", resolve)
    resolved = await DatabaseModelResolver(_NO_READ).for_frozen_job(
        2, 3, scenario, model="legacy-model", provider_id=None,
    )
    assert resolved.client is legacy_client
    resolve.assert_not_awaited()


async def test_new_memory_job_honors_frozen_provider(monkeypatch):
    frozen = object()
    resolve = AsyncMock(return_value=_resolved(frozen, provider_record_id="provider-a"))
    monkeypatch.setattr(DatabaseModelResolver, "resolve", resolve)
    resolved = await DatabaseModelResolver(_NO_READ).for_frozen_job(
        2, 3, "memory_extractor", model="frozen", provider_id="provider-a",
    )
    assert resolved.client is frozen
    assert resolve.await_args.kwargs["provider_id"] == "provider-a"


async def test_environment_fast_does_not_emit_unverified_private_protocol(monkeypatch):
    client = OpenAIClient(model="model-a", api_key="test")
    monkeypatch.setattr(resolver_module, "create_model_client", lambda **_: client)
    resolved = await DatabaseModelResolver(_NO_READ).resolve(
        None, None, "agent", effort=Effort.FAST,
    )
    assert resolved.provider_record_id is None and resolved.client is client
    assert client._thinking_kwargs(resolved.settings.effort) == {}


async def test_turbo_never_runs_teammates():
    """极速模式没有工具，队友激活解析运行边界时直接拒绝，不会被唤醒干活。"""
    runtime = AgentRuntime.__new__(AgentRuntime)
    runtime.user_id, runtime.workspace_id = 3, 2
    runtime.configuration = TurnConfiguration.for_lead(
        None, tools=platform_tools(), subagents=None, mode_slug="turbo"
    )
    source = SimpleNamespace(session=_session(), latest_turn_id=None, agent=None)
    runtime.uow = None
    runtime.requests = SimpleNamespace(read=AsyncMock(return_value=source))
    runtime._resolve_scope = AsyncMock()
    runtime._configure_agent = AsyncMock()
    with pytest.raises(AgentException, match="极速模式不能运行团队成员"):
        await runtime.teammate_launch(1, AgentType.GENERAL_PURPOSE)


async def test_subagent_rejects_turbo_before_resolving_client(monkeypatch):
    session = _session()
    session.mode_slug = "turbo"
    monkeypatch.setattr(SessionService, "runtime_model_options", Mock(return_value=session))
    runner = SubAgentRunner.__new__(SubAgentRunner)
    runner._llm_injected = False
    # 会话的模型选项经读脚本读取：替身网关在会话替身上执行脚本。
    runner.uow = ScriptUnitOfWork(RunSyncSession())
    runner.models = DatabaseModelResolver(ScriptUnitOfWork(RunSyncSession()).read)
    with pytest.raises(AgentException, match="极速模式"):
        await runner._configure_model(1, SimpleNamespace(), 2, 3)


@pytest.mark.parametrize("protocol,enabled,effort,fast,expected", [
    ("openai", False, None, None, {}),
    ("openai", False, None, "none", {"reasoning_effort": "none"}),
    ("openai", True, "high", None, {"reasoning_effort": "high"}),
    ("deepseek", False, None, None, {"extra_body": {"thinking": {"type": "disabled"}}}),
    ("chat_template", True, 4096, None, {"extra_body": {"chat_template_kwargs": {
        "thinking": True, "reasoning_effort": 4096,
    }}}),
])
def test_openai_wire_mapping_preserves_protocol_and_value_type(
    protocol, enabled, effort, fast, expected,
):
    levels = thinking_on(effort) if enabled else thinking_off()
    client = OpenAIClient(
        model="model-a", api_key="test", thinking_protocol=protocol,
        fast_reasoning_effort=fast, reasoning_levels=levels,
    )
    assert client._thinking_kwargs(Effort.HIGH) == expected


def test_build_model_honors_native_fast_mapping():
    resolved = build_model(
        _record(extra={"fast_reasoning_effort": "none"}), Effort.FAST
    )
    assert resolved.client._thinking_kwargs(resolved.settings.effort) == {
        "reasoning_effort": "none"
    }


@pytest.mark.parametrize("effort,expected", [
    ("high", {"thinking": {"type": "adaptive"}, "output_config": {"effort": "high"}}),
    (4096, {"thinking": {"type": "enabled", "budget_tokens": 4096}}),
])
def test_anthropic_wire_mapping_preserves_adaptive_or_budget(effort, expected):
    client = AnthropicClient(model="model-a", api_key="test", reasoning_levels=thinking_on(effort))
    assert client._thinking_kwargs(Effort.HIGH, 8192) == expected
    with pytest.raises(AgentException):
        AnthropicClient(
            model="model-a", api_key="test", reasoning_levels=thinking_on(8192),
        )._thinking_kwargs(Effort.HIGH, 8192)


class _Output(BaseModel):
    answer: int


async def test_openai_structured_request_keeps_selected_effort(monkeypatch):
    parse = AsyncMock(return_value=SimpleNamespace(choices=[SimpleNamespace(
        message=SimpleNamespace(parsed=_Output(answer=42)),
    )]))
    monkeypatch.setattr(openai_module, "AsyncOpenAI", lambda **_: SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(parse=parse)),
    ))
    client = OpenAIClient(
        model="model-a", api_key="test", thinking_protocol="openai",
        reasoning_levels=thinking_on("high"),
    )
    assert (await structured(client, [], _Output)).answer == 42
    assert parse.await_args.kwargs["reasoning_effort"] == "high"
    assert "temperature" not in parse.await_args.kwargs


@pytest.mark.parametrize("budget", [4096, 31744, 32512])
def test_anthropic_structured_budget_keeps_requested_output_room(monkeypatch, budget):
    monkeypatch.setattr(anthropic_module.app_settings, "llm_default_max_tokens", 32768)
    client = AnthropicClient(model="model-a", api_key="test", reasoning_levels=thinking_on(budget))
    maximum = client._structured_max_tokens(Effort.HIGH, 1024)
    assert maximum == min(budget + 1024, 32768)
    assert maximum > budget
    assert client._thinking_kwargs(Effort.HIGH, maximum)["thinking"]["budget_tokens"] == budget


async def test_anthropic_structured_retry_keeps_effort_and_signed_thinking(monkeypatch):
    from anthropic.types import ThinkingBlock, ToolUseBlock

    signed = ThinkingBlock(type="thinking", thinking="核对字段", signature="signed")
    invalid = ToolUseBlock(
        type="tool_use", id="call-1", name="emit_structured_output", input={"answer": "bad"},
    )
    valid = invalid.model_copy(update={"id": "call-2", "input": {"answer": 42}})
    create = AsyncMock(side_effect=[
        SimpleNamespace(content=[signed, invalid], stop_reason="tool_use"),
        SimpleNamespace(content=[signed, valid], stop_reason="tool_use"),
    ])

    @asynccontextmanager
    async def stream(**kwargs):
        response = await create(**kwargs)
        yield SimpleNamespace(get_final_message=AsyncMock(return_value=response))

    monkeypatch.setattr(anthropic_module, "AsyncAnthropic", lambda **_: SimpleNamespace(
        messages=SimpleNamespace(stream=stream),
    ))
    client = AnthropicClient(model="model-a", api_key="test", reasoning_levels=thinking_on("high"))
    assert (await structured(client, [], _Output)).answer == 42
    for call in create.await_args_list:
        assert call.kwargs["tool_choice"] == {"type": "auto"}
        assert call.kwargs["thinking"] == {"type": "adaptive"}
        assert call.kwargs["output_config"] == {"effort": "high"}
        assert "temperature" not in call.kwargs
    retry_messages = create.await_args_list[1].kwargs["messages"]
    assert retry_messages[0]["content"][0] == signed.model_dump(mode="json")
    assert retry_messages[0]["content"][1]["id"] == "call-1"
    assert retry_messages[1]["content"][0]["tool_use_id"] == "call-1"


async def test_turbo_loop_bypasses_skills_memory_plan_compact_and_stop(monkeypatch):
    requests = []

    class _LLM:
        provider = "openai"
        model = "model-a"

        async def stream(self, context, settings):
            requests.append({"system_prompt": context.instruction, "tools": list(context.tools)})
            yield ModelStreamEvent(
                ModelEventKind.TURN_RESULT,
                result=ModelTurnResult(text="答案", stop_reason="end_turn"),
            )

    runtime = make_agent_runtime(object(), user_id=3, workspace_id=2, llm=_LLM())
    runtime.configuration = TurnConfiguration.for_lead(
        None,
        tools=platform_tools(),
        subagents=None,
        mode_slug="turbo",
        model=runtime.configuration.model,
        database_model=True,
    )
    memory = SimpleNamespace(recall=AsyncMock())
    runtime.compact_service = SimpleNamespace(maybe_compact=AsyncMock())
    stop_hooks = AsyncMock()
    uow = loop_unit_of_work()
    session = SimpleNamespace(id=1, system_prompt="原系统提示")
    result = await run_lead_loop(
        runtime,
        session,
        SimpleNamespace(id=uuid4(), session_id=1, user_id=3, workspace_id=2),
        uow=uow,
        bus=SimpleNamespace(
            emit=AsyncMock(),
            folded_offset=None,
            reserve=AsyncMock(return_value=None),
            release=AsyncMock(),
        ),
        memory=memory,
        stop_hooks=stop_hooks,
    )
    assert not result.suspended and result.completed_message_id == 99
    assert len(requests) == 1
    assert requests[0]["tools"] == []
    assert requests[0]["system_prompt"][0].text == TURBO_PROMPT
    for call in (memory.recall, runtime.compact_service.maybe_compact, stop_hooks):
        call.assert_not_awaited()
    # 不读 Skill 目录与计划；极速模式的轮次边界不认领 lead 收件（只推进阶段）。
    reads = [name for op, name, _ in uow.calls if op == "read"]
    assert "read_skill_catalog" not in reads and "read_active_plan" not in reads
    (boundary,) = [args for op, name, args in uow.calls if name == "begin_turn_round"]
    assert boundary[2] is False


def test_turbo_completes_without_enqueuing_memory(monkeypatch):
    """极速模式完成回合：终态脚本不收记忆 Provider，记忆写入一次都不登记。"""
    monkeypatch.setattr("core.config.settings.memory_extraction_enabled", True)
    enqueue = Mock()
    monkeypatch.setattr("memory.jobs.service.MemoryJobService.enqueue_extract", enqueue)
    monkeypatch.setattr(SessionService, "complete_turn", Mock())
    db = SimpleNamespace(begin_nested=Mock())

    outcome = complete_turn(db, 1, uuid4(), 99, None, None)

    assert outcome.value is None
    enqueue.assert_not_called()
    db.begin_nested.assert_not_called()


async def test_anthropic_large_structured_budget_uses_real_sdk_stream_and_retry(monkeypatch):
    from anthropic import AsyncAnthropic

    monkeypatch.setattr(anthropic_module.app_settings, "llm_default_max_tokens", 50000)
    requests = []

    def handle(request):
        body = json.loads(request.content)
        requests.append(body)
        answer = "bad" if len(requests) == 1 else 42
        events = [
            {"type": "message_start", "message": {
                "id": "msg-1", "type": "message", "role": "assistant",
                "model": "test-model", "content": [], "stop_reason": None,
                "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 0},
            }},
            {"type": "content_block_start", "index": 0, "content_block": {
                "type": "thinking", "thinking": "", "signature": "",
            }},
            {"type": "content_block_delta", "index": 0, "delta": {
                "type": "thinking_delta", "thinking": "核对字段",
            }},
            {"type": "content_block_delta", "index": 0, "delta": {
                "type": "signature_delta", "signature": "opaque-signature",
            }},
            {"type": "content_block_stop", "index": 0},
            {"type": "content_block_start", "index": 1, "content_block": {
                "type": "tool_use", "id": "call-1", "name": "emit_structured_output",
                "input": {},
            }},
            {"type": "content_block_delta", "index": 1, "delta": {
                "type": "input_json_delta", "partial_json": json.dumps({"answer": answer}),
            }},
            {"type": "content_block_stop", "index": 1},
            {"type": "message_delta", "delta": {
                "stop_reason": "tool_use", "stop_sequence": None,
            }, "usage": {"output_tokens": 12}},
            {"type": "message_stop"},
        ]
        data = "".join(
            f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events
        )
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=data)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http_client:
        monkeypatch.setattr(
            anthropic_module, "AsyncAnthropic",
            lambda **kwargs: AsyncAnthropic(**kwargs, http_client=http_client),
        )
        client = AnthropicClient(
            model="test-model", api_key="test", max_retries=0,
            reasoning_levels=thinking_on(30000),
        )
        assert (await structured(client, [], _Output)).answer == 42
    assert len(requests) == 2
    for body in requests:
        assert body["stream"] is True
        assert body["max_tokens"] == 30256
        assert body["thinking"] == {"type": "enabled", "budget_tokens": 30000}
        assert body["tool_choice"] == {"type": "auto"}
        assert "temperature" not in body
    retry = requests[1]["messages"]
    assert retry[0]["content"][0]["signature"] == "opaque-signature"
    assert retry[0]["content"][0]["thinking"] == "核对字段"
    assert retry[1]["content"][0]["tool_use_id"] == "call-1"
