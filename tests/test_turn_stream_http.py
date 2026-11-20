"""流式接口与订阅接口的 HTTP 层测试:真实路由函数、执行包装、事件总线与本地事件流后端。

租约表用内存替身(租约 SQL 语义由 test_turn_lease_pg 覆盖):租约与取消脚本经网关替身调用内存版会话服务,
LLM 用脚本化的执行体替代。
"""

import asyncio
import json
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from api import deps as api_deps
from core.errors import AgentException, LeaseLostError
from core.events import ORCHESTRATOR_ACTOR, BlockType, RuntimeEvent, StreamEvent, Usage
from core.run_events import LocalRunEventStore
from core.run_state import TurnState, fold_all
from core.sse import HEARTBEAT_FRAME, with_heartbeat
from harness.app.uow_port import Outcome
from runtime import execution, turn_follow
from runtime.scripts import execution as lease_scripts
from runtime.scripts import follow as follow_scripts
from session import api as session_api
from session import service as session_service
from session.schemas import SessionSendMessageRequest
from session.models import TURN_ACTIVE_STATUSES
from session.service import SessionService, TurnExecutionState, TurnTermination
from tests.fixtures.harness_factory import RecordingHints, install_runtime_classes
from tests.fixtures.request_uow import ScriptGateway

pytestmark = pytest.mark.anyio

_USER = SimpleNamespace(id=1)
_WS = 1
_LEAD = ORCHESTRATOR_ACTOR


@dataclass
class _Turn:
    session_id: int
    status: str = "running"
    owner: str | None = None
    offset: int = 0


@dataclass
class _Leases:
    turns: dict[UUID, _Turn] = field(default_factory=dict)
    sessions: dict[int, str] = field(default_factory=dict)
    # 输入 ID → 负责它的回合（发言接口的流按它跟随）。
    inputs: dict[int, UUID] = field(default_factory=dict)
    # 取消收尾时补写的半截回答,按轮次记录。
    partials: dict[UUID, list[Any]] = field(default_factory=dict)


class _FakeDb:
    def __init__(self) -> None:
        self.commits = 0

    async def commit(self) -> None:
        self.commits += 1

    async def rollback(self) -> None:
        return None

    async def run_sync(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        """新路由经 run_sync 调同步的会话服务替身，替身不用数据库，传自身即可。"""
        return fn(self, *args, **kwargs)


def _turn_state(leases: _Leases, turn_id: UUID) -> TurnExecutionState | None:
    turn = leases.turns.get(turn_id)
    if turn is None:
        return None
    return TurnExecutionState(
        turn_id, turn.session_id, turn.status, turn.owner is not None, turn.offset
    )


def _session_turn_state(leases: _Leases, session_id: int, turn_id: UUID) -> TurnExecutionState:
    state = _turn_state(leases, turn_id)
    if state is None or state.session_id != session_id:
        raise AgentException.message("交互轮次不存在", status_code=404)
    return state


def _make_service(leases: _Leases) -> type:
    """内存版 SessionService(同步):只实现路由与 SSE 跟随的读脚本用到的鉴权与读取方法。"""

    class _Service:
        def __init__(self, db: object) -> None:
            self.db = db

        def require_read_access(self, session_id, user_id, workspace_id):
            return SimpleNamespace(id=session_id)

        require_write_access = require_read_access
        resolve_effective_workflow_id = staticmethod(SessionService.resolve_effective_workflow_id)

        def get_session_turn_execution(self, session_id, turn_id):
            return _session_turn_state(leases, session_id, turn_id)

        def get_active_turn(self, session_id):
            for turn_id in reversed(list(leases.turns)):
                if leases.turns[turn_id].session_id == session_id:
                    return _turn_state(leases, turn_id)
            return None

        def get_turn_execution(self, turn_id):
            return _turn_state(leases, turn_id)

        def input_turn(self, input_id):
            return leases.inputs.get(input_id)

    for name, method in _lease_methods(leases).items():
        setattr(_Service, name, method)
    return _Service


def _lease_methods(leases: _Leases) -> dict[str, Any]:
    """内存版的租约与取消（同步，与 SessionService 同名同参）：租约脚本与取消脚本经网关替身调用它们。"""

    def renew_turn_lease(self, turn_id, owner, lease_seconds):
        return leases.turns[turn_id].owner == owner

    def reserve_turn_offsets(self, turn_id, owner, count):
        turn = leases.turns[turn_id]
        if turn.owner != owner:
            raise LeaseLostError("执行租约已失效")
        first = turn.offset + 1
        turn.offset += count
        return first

    def verify_turn_lease(self, turn_id, owner):
        if leases.turns[turn_id].owner != owner:
            raise LeaseLostError("执行租约已失效")

    def finish_turn_execution(
        self,
        session_id,
        turn_id,
        owner,
        *,
        partial=None,
        cancelled=False,
        hand_back=False,
    ):
        verify_turn_lease(self, turn_id, owner)
        turn = leases.turns[turn_id]
        if hand_back and turn.status == "running":
            return None
        if turn.status == "running":
            leases.partials[turn_id] = list(partial or [])
            turn.status = "interrupted"
            leases.sessions[session_id] = "idle" if cancelled else "failed"
        turn.offset += 1
        return TurnTermination(
            turn_id, session_id, turn.status, leases.sessions[session_id], turn.offset
        )

    def release_turn_lease(self, turn_id, owner):
        if leases.turns[turn_id].owner == owner:
            leases.turns[turn_id].owner = None

    def lock_turn_for_cancel(self, session_id, turn_id):
        turn = leases.turns[turn_id]
        if turn.status not in TURN_ACTIVE_STATUSES and turn.owner is None:
            raise AgentException.message("该轮次没有执行中的任务", status_code=409)
        return SimpleNamespace(id=session_id), SimpleNamespace(id=turn_id, status=turn.status)

    def finish_turn_cancel(self, session, locked, partial):
        turn = leases.turns[locked.id]
        if turn.status == "running":
            leases.partials[locked.id] = list(partial)
        turn.owner = None
        turn.offset += 1
        if turn.status == "running":
            turn.status = "interrupted"
            leases.sessions[session.id] = "idle"
        return TurnTermination(
            locked.id, session.id, turn.status, leases.sessions[session.id], turn.offset
        )

    return {
        name: function
        for name, function in locals().items()
        if callable(function) and not name.startswith("_")
    }


class _Requests:
    """请求网关替身：写脚本交给不连数据库的会话替身执行，唤醒提示丢弃，交回 Outcome.value。"""

    async def write(self, fence: Any, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        return script(_FakeDb(), *args, **kwargs).value

    async def read(self, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        return script(_FakeDb(), *args, **kwargs)


def _claim(leases: _Leases, turn_id: UUID, owner: str) -> int:
    """像调度器那样认领租约（内存版）：已有持有者时 409。"""
    turn = leases.turns[turn_id]
    if turn.owner is not None:
        raise AgentException.message("该轮次已有执行中的任务", status_code=409)
    turn.owner = owner
    return turn.offset


@dataclass
class _Env:
    leases: _Leases
    store: LocalRunEventStore
    gate: asyncio.Event
    reached_gate: asyncio.Event
    # 停止打断 body 时挂起已经提交（轮次改成等人），模拟停止赶上本次执行挂起。
    suspend_on_stop: bool = False


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch):
    leases = _Leases()
    store = LocalRunEventStore(maxlen=5000)
    service = _make_service(leases)
    monkeypatch.setattr(session_service, "SessionService", service)
    monkeypatch.setattr(follow_scripts, "SessionService", service)
    monkeypatch.setattr(lease_scripts, "SessionService", service)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: store)
    monkeypatch.setattr(turn_follow, "STREAM_BLOCK_MS", 100)
    environment = _Env(leases, store, asyncio.Event(), asyncio.Event())
    install_runtime_classes(monkeypatch, agent=_scripted_runtime(environment))
    yield environment
    await execution.shutdown_executions(timeout=1)


def _scripted_runtime(env: _Env) -> type:
    """替身 AgentRuntime:start 建轮次、像调度器那样认领租约,再启动后台执行。"""

    class _Runtime:
        def __init__(self, requests, user_id, workspace_id) -> None:
            self.requests = requests

        async def start(self, session_id, content, **kwargs) -> execution.ExecutionHandle:
            sid = session_id or 42
            turn_id = uuid4()
            env.leases.turns[turn_id] = _Turn(session_id=sid)
            env.leases.sessions[sid] = "running"
            owner = execution.new_lease_owner()
            offset = _claim(env.leases, turn_id, owner)

            async def body(bus) -> None:
                await bus.emit(RuntimeEvent.session_ready(sid, "标题", "running"))
                await bus.emit(StreamEvent.turn_start(_LEAD, sid))
                await bus.emit(StreamEvent.block_start(_LEAD, sid, 0, BlockType.TEXT))
                await bus.emit(StreamEvent.text_delta(_LEAD, sid, 0, "第一段"))
                env.reached_gate.set()
                try:
                    await env.gate.wait()
                except asyncio.CancelledError:
                    if env.suspend_on_stop:
                        env.leases.turns[turn_id].status = "awaiting_interaction"
                    raise
                await bus.emit(StreamEvent.text_delta(_LEAD, sid, 0, "第二段"))
                await bus.emit(StreamEvent.block_stop(_LEAD, sid, 0))
                await bus.emit(StreamEvent.turn_end(_LEAD, sid, "end_turn", Usage()))
                env.leases.turns[turn_id].status = "completed"
                env.leases.sessions[sid] = "idle"

            return await execution.launch_turn_execution(
                turn_id=turn_id,
                session_id=sid,
                owner=owner,
                start_offset=offset,
                body=body,
                leases=execution.TurnLeases(ScriptGateway(_FakeDb())),
                hints=RecordingHints(),
            )

    return _Runtime


def _parse(chunk: str) -> dict[str, Any] | None:
    if chunk == HEARTBEAT_FRAME:
        return None
    assert chunk.startswith("data: ") and chunk.endswith("\n\n")
    return json.loads(chunk[len("data: ") : -2])


async def _frames(iterator, *, until: str = "run_end") -> list[dict[str, Any]]:
    frames: list[dict[str, Any]] = []
    async for chunk in iterator:
        frame = _parse(chunk)
        if frame is None:
            continue
        frames.append(frame)
        if frame["type"] == until:
            break
    return frames


def _gateway() -> ScriptGateway:
    """请求网关替身：读写脚本交给不连数据库的会话替身执行，数据层按类换成内存版。"""
    return ScriptGateway(_FakeDb())


async def _send() -> Any:
    payload = SessionSendMessageRequest(content="你好")
    agent_service = await api_deps.get_agent_service(_Requests(), _USER, _WS)
    return await session_api.send_message(payload, _gateway(), _USER, _WS, agent_service)


async def _cancel(session_id: int, turn_id: UUID) -> Any:
    """经真实的 get_agent_service 装配，调用取消轮次接口。"""
    agent_service = await api_deps.get_agent_service(_Requests(), _USER, _WS)
    return await session_api.cancel_turn_execution(
        session_id, turn_id, _REQUEST, _gateway(), _USER, _WS, agent_service
    )


async def _wait_done(turn_id: UUID) -> None:
    task = execution.local_execution_task(turn_id)
    if task is not None:
        await asyncio.wait({task}, timeout=3)

_REQUEST = SimpleNamespace(state=SimpleNamespace(request_id="req-test"))


async def test_post_first_frame_has_turn_id_and_ends_with_run_end(env: _Env) -> None:
    env.gate.set()
    response = await _send()
    frames = await _frames(response.body_iterator)

    assert response.headers["cache-control"] == "no-cache"
    assert response.headers["x-accel-buffering"] == "no"
    first, last = frames[0], frames[-1]
    assert first["type"] == "run_started" and UUID(first["turn_id"]) in env.leases.turns
    assert [f["type"] for f in frames[1:3]] == ["session_ready", "turn_start"]
    assert (last["type"], last["status"]) == ("run_end", "completed")
    assert last["turn_id"] == first["turn_id"]
    sequences = [frame["sequence"] for frame in frames]
    assert sequences == sorted(sequences)
    text = "".join(f.get("text", "") for f in frames if f["type"] == "text_delta")
    assert text == "第一段第二段"


async def test_client_disconnect_does_not_cancel_execution(env: _Env) -> None:
    response = await _send()
    iterator = response.body_iterator
    first = _parse(await anext(iterator))
    await env.reached_gate.wait()
    await iterator.aclose()  # 客户端断开:只停止跟随

    env.gate.set()
    turn_id = UUID(first["turn_id"])
    await _wait_done(turn_id)

    entries = [event for _, event in (await env.store.capture(str(turn_id))).entries]
    assert entries[-1]["type"] == "run_end" and entries[-1]["status"] == "completed"
    assert env.leases.turns[turn_id].owner is None
    assert env.leases.turns[turn_id].status == "completed"


async def test_subscribe_mid_run_gets_snapshot_then_follows(env: _Env) -> None:
    response = await _send()
    first = _parse(await anext(response.body_iterator))
    turn_id = UUID(first["turn_id"])
    await env.reached_gate.wait()

    subscription = await session_api.subscribe_turn_events(42, turn_id, _gateway(), _USER, _WS)
    sub = subscription.body_iterator
    snapshot = _parse(await anext(sub))
    assert snapshot["type"] == "run_snapshot" and snapshot["state"]["status"] == "running"
    assert snapshot["state"]["actors"][0]["blocks"][0]["text"] == "第一段"

    env.gate.set()
    rest = await _frames(sub)
    final = fold_all(TurnState.from_dict(snapshot["state"]), rest)
    assert rest[-1]["type"] == "run_end"
    assert final.status == "completed"
    assert final.actors[0].blocks[0].text == "第一段第二段"
    await _frames(response.body_iterator)


async def test_injected_message_follows_active_turn_after_input_queued(env: _Env) -> None:
    """P1:发言注入已有的活跃回合时,流式响应先发 input_queued(回显客户端发言ID),再按订阅语义(快照 → 后续事件
    → run_end)跟随该回合;不再返回 409。"""
    response = await _send()
    first = _parse(await anext(response.body_iterator))
    turn_id = UUID(first["turn_id"])
    await env.reached_gate.wait()
    handle = execution.ExecutionHandle(turn_id, 42, 0, "0-0", input_id=5, client_input_id="msg-5")
    # 这个回合在下一个轮次边界认领了这条发言：流跟随到它结束，不切换。
    env.leases.inputs[5] = turn_id

    injected = turn_follow.follow_execution(handle, _gateway().read)
    queued = await anext(injected)
    snapshot = await anext(injected)
    env.gate.set()
    rest = [frame async for frame in injected]

    assert queued == {
        "type": "input_queued",
        "session_id": 42,
        "turn_id": str(turn_id),
        "input_id": 5,
        "client_input_id": "msg-5",
    }
    assert snapshot["type"] == "run_snapshot"
    assert snapshot["state"]["actors"][0]["blocks"][0]["text"] == "第一段"
    assert rest[-1]["type"] == "run_end" and rest[-1]["status"] == "completed"
    await _frames(response.body_iterator)


@pytest.mark.parametrize("status", ["queued", "running"])
async def test_turn_waiting_for_scheduler_is_followed_until_claimed(env: _Env, status: str) -> None:
    """待认领(queued)与中断后待续跑(running 而没有租约)的回合还会有事件:跟随方继续等,不合成 run_end。"""
    turn_id = uuid4()
    env.leases.turns[turn_id] = _Turn(session_id=42, status=status)
    handle = execution.ExecutionHandle(turn_id, 42, 0, "0-0")
    follower = asyncio.ensure_future(anext(turn_follow.follow_execution(handle, _gateway().read)))

    await asyncio.sleep(0.5)
    assert not follower.done()
    follower.cancel()


async def test_subscribe_after_completion_returns_snapshot_and_run_end(env: _Env) -> None:
    env.gate.set()
    frames = await _frames((await _send()).body_iterator)
    turn_id = UUID(frames[0]["turn_id"])
    await _wait_done(turn_id)

    subscription = await session_api.subscribe_turn_events(42, turn_id, _gateway(), _USER, _WS)
    replay = await _frames(subscription.body_iterator)

    assert [frame["type"] for frame in replay] == ["run_snapshot", "run_end"]
    assert replay[0]["state"]["status"] == "completed"
    assert replay[0]["state"]["actors"][0]["blocks"][0]["text"] == "第一段第二段"
    assert replay[1] == frames[-1]


async def test_subscribe_expired_key_returns_expired_run_end(env: _Env) -> None:
    turn_id = uuid4()
    env.leases.turns[turn_id] = _Turn(session_id=42, status="completed", offset=17)

    subscription = await session_api.subscribe_turn_events(42, turn_id, _gateway(), _USER, _WS)
    frames = await _frames(subscription.body_iterator)

    assert frames == [
        {
            "type": "run_end",
            "turn_id": str(turn_id),
            "status": "completed",
            "expired": True,
            "sequence": 17,
        }
    ]
    with pytest.raises(AgentException) as missing:
        await session_api.subscribe_turn_events(43, turn_id, _gateway(), _USER, _WS)
    assert missing.value.status_code == 404


async def test_active_turn_and_cancel(env: _Env) -> None:
    response = await _send()
    first = _parse(await anext(response.body_iterator))
    turn_id = UUID(first["turn_id"])
    await env.reached_gate.wait()

    active = await session_api.get_active_turn(42, _REQUEST, _gateway(), _USER, _WS)
    assert active["data"].turn_id == turn_id and active["data"].executing is True

    cancelled = await _cancel(42, turn_id)
    assert (cancelled["data"].status, cancelled["data"].session_status) == ("interrupted", "idle")
    # 本进程任务自己收尾:半截回答与 interrupted/idle 同一次 finish_turn_execution 提交。
    assert [(d.role, d.content) for d in env.leases.partials[turn_id]] == [
        ("assistant", [{"kind": "text", "text": "第一段"}])
    ]

    rest = await _frames(response.body_iterator)
    assert rest[-1]["type"] == "run_end"
    assert rest[-1]["status"] == "interrupted" and rest[-1]["cancelled"] is True
    task = execution.local_execution_task(turn_id)
    assert task is None or task.done()
    after = await session_api.get_active_turn(42, _REQUEST, _gateway(), _USER, _WS)
    assert after["data"].executing is False and after["data"].status == "interrupted"
    with pytest.raises(AgentException) as again:
        await _cancel(42, turn_id)
    assert again.value.status_code == 409


def _stop_waiting_in_memory(monkeypatch: pytest.MonkeyPatch, env: _Env) -> list[Any]:
    """与暂停点取消同一条收尾的内存版（真实收尾见 tests/test_turn_stop_pg.py）：轮次 interrupted、清租约，
    为会话快照、turn_end 与 run_end 分配三个连续 offset，终态带回两个收尾事件。返回被交给它的轮次。"""
    stopped: list[Any] = []

    def stop_waiting_turn(db: Any, locked: Any) -> Outcome[TurnTermination]:
        stopped.append((locked.id, locked.status))
        turn = env.leases.turns[locked.id]
        turn.status, turn.owner, turn.offset = "interrupted", None, turn.offset + 3
        env.leases.sessions[turn.session_id] = "idle"
        closing = (
            RuntimeEvent.session_ready(turn.session_id, "标题", "idle"),
            StreamEvent.turn_end(_LEAD, turn.session_id, "user_cancelled", None),
        )
        termination = TurnTermination(
            locked.id, turn.session_id, "interrupted", "idle", turn.offset, closing=closing
        )
        return Outcome(termination)

    monkeypatch.setattr(lease_scripts, "stop_waiting_turn", stop_waiting_turn)
    return stopped


async def test_cancel_awaiting_interaction_turn_stops_it(
    env: _Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """等人的回合也能停止（P1，2026-11-20 拍板）：取消脚本锁内看到它在等人，交给与暂停点取消同一条收尾；
    接口 200，提交之后按序补写终态带回的会话快照、turn_end 与 run_end，offset 紧排在 run_end 之前。"""
    turn_id = uuid4()
    env.leases.turns[turn_id] = _Turn(
        session_id=42, status="awaiting_interaction", owner="x", offset=5
    )
    env.leases.sessions[42] = "running"
    stopped = _stop_waiting_in_memory(monkeypatch, env)

    cancelled = await _cancel(42, turn_id)
    entries = [event for _, event in (await env.store.capture(str(turn_id))).entries]

    assert stopped == [(turn_id, "awaiting_interaction")]
    assert (cancelled["data"].status, cancelled["data"].session_status) == ("interrupted", "idle")
    assert [(event["type"], event["sequence"]) for event in entries] == [
        ("session_ready", 6),
        ("turn_end", 7),
        ("run_end", 8),
    ]
    assert entries[-1]["status"] == "interrupted" and entries[-1]["cancelled"] is True


async def test_stop_racing_suspension_still_stops_the_turn(
    env: _Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """停止赶上本次执行挂起：读状态时还在执行，本进程任务收尾时挂起已提交、按挂起写了 run_end。停止不把
    awaiting_interaction 当结果交回，接着走取消脚本，按等人的回合停掉；事件流在挂起的 run_end 之后补写收尾三帧。"""
    env.suspend_on_stop = True
    stopped = _stop_waiting_in_memory(monkeypatch, env)
    response = await _send()
    turn_id = UUID(_parse(await anext(response.body_iterator))["turn_id"])
    await env.reached_gate.wait()

    cancelled = await _cancel(42, turn_id)
    entries = [event for _, event in (await env.store.capture(str(turn_id))).entries]
    await _frames(response.body_iterator)

    assert stopped == [(turn_id, "awaiting_interaction")]
    assert (cancelled["data"].status, cancelled["data"].session_status) == ("interrupted", "idle")
    assert [(event["type"], event.get("status")) for event in entries[-4:]] == [
        ("run_end", "awaiting_interaction"),
        ("session_ready", None),
        ("turn_end", None),
        ("run_end", "interrupted"),
    ]


async def test_heartbeat_and_stream_error_frames() -> None:
    async def _slow():
        await asyncio.sleep(0.35)
        yield {"type": "run_end"}

    async def _broken():
        raise RuntimeError("redis down")
        yield {}

    slow = [chunk async for chunk in with_heartbeat(_slow(), heartbeat_seconds=0.1)]
    broken = [chunk async for chunk in with_heartbeat(_broken(), heartbeat_seconds=0.1)]

    assert slow[0] == HEARTBEAT_FRAME == ": heartbeat\n\n"
    assert _parse(slow[-1]) == {"type": "run_end"}
    assert _parse(broken[-1])["type"] == "stream_error"
