"""AgentRuntime 准入:先按准入规则读一次目标会话并结束读事务,在事务之外执行 UserPromptSubmit,附加上下文随
发言入队(建 queued 回合或注入活跃回合)并提交,提交之后才把唤醒提示交给调度器,准入本身不启动执行;
恢复人工交互仍是认领原轮次的租约并提交后启动后台执行(第 8 步改)。"""

from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from core.errors import AgentException
from core.wake import WakeHint
from runtime import agent as agent_module
from runtime.agent import AgentRuntime

pytestmark = pytest.mark.anyio


class _Log:
    def __init__(self) -> None:
        self.calls: list[str] = []


class _Db:
    def __init__(self, log: _Log) -> None:
        self.log = log

    async def commit(self) -> None:
        self.log.calls.append("commit")


class _Hints:
    def __init__(self, log: _Log) -> None:
        self.log = log
        self.wakes: list[WakeHint] = []

    def hint(self, wake: WakeHint) -> None:
        self.log.calls.append("hint")
        self.wakes.append(wake)


class _SessionService:
    def __init__(self, log: _Log, *, claim_conflict: bool = False) -> None:
        self.log = log
        self.turn = SimpleNamespace(id=uuid4())
        self.claim_conflict = claim_conflict
        self.claimed: tuple[Any, str] | None = None

    async def message_mode(
        self, session_id, user_id, workspace_id, agent_id, team_definition_id, model_options
    ):
        self.log.calls.append("mode")
        return (model_options or {}).get("mode_slug", "standard")

    async def admit_message(self, session_id, content, user_id, workspace_id, agent_id, **kwargs):
        self.log.calls.append("admit")
        self.admitted = kwargs
        injected = session_id is not None
        return SimpleNamespace(
            session=SimpleNamespace(id=42),
            turn_id=self.turn.id,
            start_offset=7 if injected else 0,
            input_id=3 if injected else None,
            wake=() if injected else (WakeHint("turn", self.turn.id),),
        )

    async def claim_turn_lease(self, turn_id, owner, lease_seconds):
        self.log.calls.append("claim")
        if self.claim_conflict:
            raise AgentException.message("该轮次已有执行中的任务", status_code=409)
        self.claimed = (turn_id, owner)
        return 5


def _runtime(log: _Log, service: _SessionService) -> AgentRuntime:
    runtime = AgentRuntime.__new__(AgentRuntime)
    runtime.db = _Db(log)
    runtime.user_id = 1
    runtime.workspace_id = 1
    runtime.llm = object()
    runtime.sessions = service
    runtime.hints = _Hints(log)
    # _launch 只读这两个属性搭后台闭包；fake launch 不执行 body，不会真打开会话或重建运行时。
    runtime._session_factory = object()
    runtime._rebuild = object()
    return runtime


def _fake_launch(log: _Log, launched: list[dict[str, Any]]):
    async def _launch(**kwargs: Any) -> Any:
        log.calls.append("launch")
        launched.append(kwargs)
        return SimpleNamespace(turn_id=kwargs["turn_id"], start_offset=kwargs["start_offset"])

    return _launch


async def test_start_commits_queued_turn_then_hints_scheduler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """新回合:入队建 queued 回合 → 提交 → 交提示;不认领租约、不启动执行,从事件流开头跟随。"""
    log, launched = _Log(), []
    service = _SessionService(log)
    monkeypatch.setattr(agent_module, "launch_turn_execution", _fake_launch(log, launched))
    runtime = _runtime(log, service)

    handle = await runtime.start(None, "你好")

    assert log.calls == ["mode", "commit", "admit", "commit", "hint"]
    assert runtime.hints.wakes == [WakeHint("turn", service.turn.id)]
    assert (handle.turn_id, handle.session_id, handle.start_offset) == (service.turn.id, 42, 0)
    assert (handle.start_cursor, handle.input_id) == ("0-0", None)
    assert launched == [] and service.claimed is None


async def test_start_injects_into_active_turn_without_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """注入活跃回合:不建回合、不交提示;句柄带 input_id,跟随方按订阅语义跟随该回合(P1)。"""
    log = _Log()
    service = _SessionService(log)
    runtime = _runtime(log, service)

    handle = await runtime.start(42, "补一句")

    assert log.calls == ["mode", "commit", "admit", "commit"]
    assert (handle.turn_id, handle.start_offset, handle.input_id) == (service.turn.id, 7, 3)


async def test_start_runs_prompt_hook_outside_transaction_and_enqueues_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """UserPromptSubmit 在读事务结束之后、入队之前执行一次,附加上下文作为输入的数据交给准入(§8.1);
    新会话还没有 ID,hook 收到的 session_id 为 None。"""
    log = _Log()
    service = _SessionService(log)
    runtime = _runtime(log, service)
    seen: list[tuple[Any, str]] = []

    async def hook(session_id: Any, content: str) -> str:
        log.calls.append("hook")
        seen.append((session_id, content))
        return "附加"

    monkeypatch.setattr(agent_module, "apply_user_prompt_hooks", hook)

    await runtime.start(None, "你好")
    await runtime.start(42, "补一句")

    assert log.calls == [
        *("mode", "commit", "hook", "admit", "commit", "hint"),
        *("mode", "commit", "hook", "admit", "commit"),
    ]
    assert seen == [(None, "你好"), (42, "补一句")]
    assert service.admitted == {"additional_context": "附加"}


async def test_start_skips_prompt_hook_in_turbo_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """极速模式不执行 UserPromptSubmit:准入不带附加上下文。"""
    log = _Log()
    service = _SessionService(log)
    runtime = _runtime(log, service)
    monkeypatch.setattr(agent_module, "apply_user_prompt_hooks", _unexpected_hook)

    await runtime.start(42, "补一句", model_options={"mode_slug": "turbo"})

    assert "hook" not in log.calls
    assert service.admitted == {"model_options": {"mode_slug": "turbo"}}


async def _unexpected_hook(*args: Any) -> None:
    raise AssertionError("极速模式不应执行 UserPromptSubmit")


async def test_start_resume_claims_existing_turn_after_saving_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log, launched = _Log(), []
    service = _SessionService(log)
    runtime = _runtime(log, service)
    monkeypatch.setattr(agent_module, "launch_turn_execution", _fake_launch(log, launched))

    async def _prepare(session_id, request_id, kind, response_payload):
        log.calls.append("prepare_response")
        return service.turn.id

    monkeypatch.setattr(runtime, "prepare_interaction_response", _prepare)

    await runtime.start_resume(42, uuid4(), "tool_approval", {"decision": "approve"})

    assert log.calls == ["prepare_response", "claim", "commit", "launch"]
    assert service.claimed[0] == service.turn.id


async def test_start_resume_conflict_does_not_launch(monkeypatch: pytest.MonkeyPatch) -> None:
    log, launched = _Log(), []
    service = _SessionService(log, claim_conflict=True)
    runtime = _runtime(log, service)
    monkeypatch.setattr(agent_module, "launch_turn_execution", _fake_launch(log, launched))

    async def _prepare(session_id, request_id, kind, response_payload):
        return service.turn.id

    monkeypatch.setattr(runtime, "prepare_interaction_response", _prepare)

    with pytest.raises(AgentException) as exc_info:
        await runtime.start_resume(42, uuid4(), "tool_approval", {"decision": "approve"})
    assert exc_info.value.status_code == 409
    assert launched == [] and "commit" not in log.calls
