"""AgentRuntime 准入:请求不持有会话,每一步一个工作单元——新会话先建会话(写)→ 读脚本校验目标与模型选项 →
事务之外执行 UserPromptSubmit → 写脚本让发言连同附加上下文入队(建 queued 回合或注入活跃回合),网关提交之后才把
唤醒提示交给调度器,准入本身不启动执行;人工交互的决定经网关提交后立即返回,不认领租约、不启动执行(调度器认领
已决定的回合)。"""

from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from core.events import ORCHESTRATOR_ACTOR, RuntimeEvent, StreamEvent
from core.wake import WakeHint
from runtime import agent as agent_module
from runtime.agent import AgentRuntime
from runtime.scripts.admission import Admitted
from runtime.scripts.interaction import Decided
from session.service import MessagePreview, ModelOptionsView

pytestmark = pytest.mark.anyio


class _Log:
    def __init__(self) -> None:
        self.calls: list[str] = []


_NEW_SESSION_ID = 41


class _Requests:
    """请求网关替身：按脚本名记下先后。建会话交回新会话 ID；读脚本 preview_message 交回请求带的（或会话的）模式；
    写脚本 admit_message 新会话（41）的首条发言建回合（提交后交出唤醒提示），已有会话的发言注入活跃回合。"""

    def __init__(self, log: _Log) -> None:
        self.log = log
        self.turn_id = uuid4()
        self.opened: list[Any] = []
        self.admitted: list[tuple[Any, str, str | None]] = []
        self.wakes: list[WakeHint] = []

    async def read(self, script: Any, /, *args: Any) -> Any:
        assert script.__name__ == "preview_message", script.__name__
        self.log.calls.append("preview")
        (target,) = args
        mode = (target.model_options or {}).get("mode_slug", "standard")
        view = SimpleNamespace(id=target.session_id, mode_slug=mode)
        options = ModelOptionsView(target.workspace_id, target.user_id, mode, "fast", None, {})
        return MessagePreview(session=view, options=options)  # type: ignore[arg-type]

    async def write(self, fence: Any, script: Any, /, *args: Any) -> Any:
        assert fence is None
        if script.__name__ == "open_session":
            self.log.calls.append("open")
            self.opened.append(args[0])
            return _NEW_SESSION_ID
        assert script.__name__ == "admit_message", script.__name__
        target, content, additional_context = args
        self.log.calls.append("admit")
        self.admitted.append((target, content, additional_context))
        injected = target.session_id != _NEW_SESSION_ID
        if not injected:
            # 网关提交之后交出唤醒提示。
            self.log.calls.append("hint")
            self.wakes.append(WakeHint("turn", self.turn_id))
        return Admitted(
            session_id=target.session_id,
            turn_id=self.turn_id,
            start_offset=7 if injected else 0,
            input_id=3 if injected else None,
        )


def _runtime(log: _Log) -> AgentRuntime:
    runtime = AgentRuntime.__new__(AgentRuntime)
    runtime.user_id = 1
    runtime.workspace_id = 1
    runtime.llm = object()
    runtime.bus = object()
    runtime.uow = None
    runtime.requests = _Requests(log)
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
    """新会话:先建会话 → 读校验 → 入队建 queued 回合(提交后交提示);不认领租约、不启动执行,从事件流开头跟随。"""
    log, launched = _Log(), []
    monkeypatch.setattr(agent_module, "launch_turn_execution", _fake_launch(log, launched))
    runtime = _runtime(log)

    handle = await runtime.start(None, "你好")

    requests = runtime.requests
    assert log.calls == ["open", "preview", "admit", "hint"]
    assert requests.wakes == [WakeHint("turn", requests.turn_id)]
    assert (handle.turn_id, handle.session_id, handle.start_offset) == (requests.turn_id, 41, 0)
    assert (handle.start_cursor, handle.input_id) == ("0-0", None)
    assert launched == []


async def test_start_injects_into_active_turn_without_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """注入活跃回合:不建回合、不交提示;句柄带 input_id,跟随方按订阅语义跟随该回合(P1)。"""
    log = _Log()
    runtime = _runtime(log)

    handle = await runtime.start(42, "补一句")

    assert log.calls == ["preview", "admit"]
    assert (handle.turn_id, handle.start_offset, handle.input_id) == (
        runtime.requests.turn_id,
        7,
        3,
    )


async def test_start_runs_prompt_hook_outside_transaction_and_enqueues_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """UserPromptSubmit 在读脚本之后、入队写之前执行一次(两次工作单元之间,不在任何事务里),附加上下文作为输入的
    数据交给入队写(§8.1);新会话先由写脚本建好并提交,hook 收到的是真实会话 ID。"""
    log = _Log()
    runtime = _runtime(log)
    seen: list[tuple[Any, str]] = []

    async def hook(session_id: Any, content: str) -> str:
        log.calls.append("hook")
        seen.append((session_id, content))
        return "附加"

    monkeypatch.setattr(agent_module, "apply_user_prompt_hooks", hook)

    await runtime.start(None, "你好")
    await runtime.start(42, "补一句")

    assert log.calls == [
        *("open", "preview", "hook", "admit", "hint"),
        *("preview", "hook", "admit"),
    ]
    assert seen == [(_NEW_SESSION_ID, "你好"), (42, "补一句")]
    assert [context for _, _, context in runtime.requests.admitted] == ["附加", "附加"]


async def test_start_skips_prompt_hook_in_turbo_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """极速模式不执行 UserPromptSubmit:准入不带附加上下文,模型选项原样交给入队写。"""
    log = _Log()
    runtime = _runtime(log)
    monkeypatch.setattr(agent_module, "apply_user_prompt_hooks", _unexpected_hook)

    await runtime.start(42, "补一句", model_options={"mode_slug": "turbo"})

    assert "hook" not in log.calls
    ((target, _, context),) = runtime.requests.admitted
    assert (target.model_options, context) == ({"mode_slug": "turbo"}, None)


async def test_new_session_hook_failure_leaves_session_without_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """新会话已建好并提交之后 hook 失败：请求以该错误失败，不入队、不建回合（会话已建、没有输入，可在其中重发）。"""
    log = _Log()
    runtime = _runtime(log)

    async def failing(session_id: int, content: str) -> str:
        log.calls.append("hook")
        raise RuntimeError("hook 不可用")

    monkeypatch.setattr(agent_module, "apply_user_prompt_hooks", failing)

    with pytest.raises(RuntimeError):
        await runtime.start(None, "你好")

    assert log.calls == ["open", "preview", "hook"]


async def _unexpected_hook(*args: Any) -> None:
    raise AssertionError("极速模式不应执行 UserPromptSubmit")


class _DecisionUow:
    """决定用的工作单元替身：读脚本交回请求所属轮次，写脚本交回给定的决定结果，记下先后。"""

    def __init__(self, log: _Log, decided: Any) -> None:
        self.log = log
        self.decided = decided

    async def read(self, script: Any, /, *args: Any) -> Any:
        self.log.calls.append(f"read:{script.__name__}")
        return self.decided.turn_id

    async def write(self, fence: Any, script: Any, /, *args: Any) -> Any:
        assert fence is None, "决定不代表任何运行的写，不带围栏"
        self.log.calls.append(f"write:{script.__name__}")
        return self.decided


def _resume_runtime(
    monkeypatch: pytest.MonkeyPatch, log: _Log, decided: Any, ended: list[Any]
) -> AgentRuntime:
    runtime = _runtime(log)
    runtime.bus = object()
    runtime.tools = object()
    runtime.requests = _DecisionUow(log, decided)

    async def cursor(turn_id: Any) -> str:
        log.calls.append("cursor")
        return "9-0"

    async def run_end(
        turn_id: Any, termination: Any, *, cancelled: bool, closing: tuple[Any, ...] = ()
    ) -> None:
        log.calls.append("run_end")
        ended.append((turn_id, termination, cancelled, closing))

    monkeypatch.setattr(agent_module, "stream_cursor", cursor)
    monkeypatch.setattr(agent_module, "write_detached_run_end", run_end)
    monkeypatch.setattr(agent_module, "launch_turn_execution", _fake_launch(log, []))
    return runtime


async def test_start_resume_records_decision_without_claiming_or_launching(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """决定（§11.2）：请求不持有会话，事件流游标在决定之前取，决定脚本经请求网关提交后立即返回；不认领租约、
    不启动执行（调度器认领已决定的回合），跟随方从决定时的 offset 之后接着看。"""
    log, ended = _Log(), []
    turn_id = uuid4()
    runtime = _resume_runtime(monkeypatch, log, Decided(turn_id, 42, 17), ended)

    handle = await runtime.start_resume(42, uuid4(), "tool_approval", {"decision": "allow_once"})

    assert log.calls == ["read:interaction_turn", "cursor", "write:decide_interaction"]
    assert (handle.turn_id, handle.session_id, handle.start_offset) == (turn_id, 42, 17)
    assert (handle.start_cursor, handle.follow, handle.input_id) == ("9-0", "next_run", None)
    assert ended == []


async def test_start_resume_replay_follows_by_subscription(monkeypatch: pytest.MonkeyPatch) -> None:
    """同一决定的重放什么都不改：按订阅语义返回现状。"""
    log, ended = _Log(), []
    runtime = _resume_runtime(monkeypatch, log, Decided(uuid4(), 42, 30, replay=True), ended)

    handle = await runtime.start_resume(42, uuid4(), "tool_approval", {"decision": "allow_once"})

    assert handle.follow == "subscribe" and ended == []


async def test_cancelled_question_writes_closing_events_then_run_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """提问被取消：决定脚本已中断回合，提交之后按序补写脚本交回的会话快照与 turn_end，再补写 run_end(cancelled)，
    跟随方按订阅语义读到 run_end 即结束。"""
    log, ended = _Log(), []
    turn_id = uuid4()
    termination = SimpleNamespace(turn_id=turn_id, status="interrupted", offset=18)
    closing = (
        RuntimeEvent.session_ready(42, "天气", "idle"),
        StreamEvent.turn_end(ORCHESTRATOR_ACTOR, 42, "user_cancelled", None),
    )
    decided = Decided(
        turn_id, 42, 17, termination=termination, closing=closing  # type: ignore[arg-type]
    )
    runtime = _resume_runtime(monkeypatch, log, decided, ended)

    handle = await runtime.start_resume(42, uuid4(), "user_question", {"decision": "cancel"})

    assert log.calls[-1] == "run_end"
    assert ended == [(turn_id, termination, True, closing)]
    assert (handle.start_offset, handle.follow) == (17, "subscribe")
