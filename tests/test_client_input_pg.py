"""客户端发言ID（client_input_id）的真实 PostgreSQL 回归（前端联调；docs/short-transaction-design.md §8.1、§8.5）。

前端为每条发言生成 ID 随请求提交：关联不依赖流是否送达，同时是幂等键（范围是发起用户，新会话的请求还没有会话 ID）。
- 重复提交（网络重试）不建第二条输入、不再执行 UserPromptSubmit，返回跟随原发言的流（按订阅语义）：原发言是某回合的
  起始消息时订阅那个回合，排队中的与注入时同形（input_queued → 按这条输入跟随）；新会话的重试不再建会话；
- 两个相同请求并发：都在对方入队之前读过时各自执行一次 hook，入队撞唯一索引（按约束名识别）的一方不再入队、撤回自己
  先建的新会话，按先入队的那条返回；只入队一次；
- 同一 ID 用在会话或正文不同的发言上：409，什么都不改；
- 回显：排队发言接口的条目带 client_input_id（没传为 null）；input_queued、input_claimed、快照与消息列表的回显见
  tests/test_input_claim_pg.py、tests/test_input_queue_pg.py、tests/test_turn_stream_http.py。
team_pg 搭法：真实提交、结束物理删除。
"""

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

import hooks as hooks_module
from core.errors import AgentException
from hooks import HookContext, HookEvent, HookOutcome, HookRegistry
from runtime import turn_follow
from session import api as session_api
from session.schemas import SessionSendMessageRequest
from session.service import Admission, ClientInputReplay, SessionService
from tests.fixtures.harness_factory import make_agent_runtime
from tests.fixtures.team_pg import TeamPg
from tests.test_input_queue_pg import (
    BLOCKED_SECONDS,
    LIMIT_SECONDS,
    _follow,
    _prompt_hook,
    _ScriptedLLM,
    _settle,
    _text,
    env,  # noqa: F401  夹具：lead 回合真实执行
)

pytestmark = pytest.mark.anyio


async def _send(
    env: TeamPg, session_id: int | None, content: str, client_input_id: str | None
) -> Any:
    """发消息（主运行时 start）；新会话记进本测试的会话。"""
    runtime = make_agent_runtime(
        user_id=env.user_id,
        workspace_id=env.workspace_id,
        harness=env.harness(),
        llm=_ScriptedLLM(),
    )
    handle = await runtime.start(session_id, content, client_input_id=client_input_id)
    env.extra_sessions.add(handle.session_id)
    return handle


async def _client_inputs(env: TeamPg, client_input_id: str) -> list[Any]:
    return await env.rows(
        "SELECT id, session_id, content, consumed_turn_id, additional_context FROM session_inputs "
        "WHERE user_id = :u AND client_input_id = :c",
        u=env.user_id,
        c=client_input_id,
    )


async def _sessions(env: TeamPg) -> list[Any]:
    return await env.rows(
        "SELECT id, is_deleted FROM sessions WHERE user_id = :u ORDER BY id", u=env.user_id
    )


async def _pending(env: TeamPg) -> list[Any]:
    response = await session_api.list_pending_inputs(
        env.session_id,
        SimpleNamespace(state=SimpleNamespace(request_id="client-input")),
        env.harness().detached_uow(),
        SimpleNamespace(id=env.user_id),  # type: ignore[arg-type]
        env.workspace_id,
    )
    return [item.model_dump(mode="json") for item in response["data"]]


async def test_retry_of_new_turn_message_replays_its_turn(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """新回合的起始发言重复提交：不建第二条输入、hook 只执行一次；返回的流按订阅语义跟随那个回合
    （run_snapshot → run_end），回合只跑一次。"""
    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: env.store)
    seen = _prompt_hook(monkeypatch)

    first = await _send(env, env.session_id, "北京天气怎么样", "msg-1")
    await _settle(env, _ScriptedLLM(_text("晴")))
    again = await _send(env, env.session_id, "北京天气怎么样", "msg-1")
    frames = await asyncio.wait_for(_follow(env, again), LIMIT_SECONDS)

    (stored,) = await _client_inputs(env, "msg-1")
    assert (stored.consumed_turn_id, stored.additional_context) == (
        first.turn_id,
        "[补充:北京天气怎么样]",
    )
    assert seen == [(env.session_id, "北京天气怎么样")]
    assert (first.input_id, first.client_input_id, first.follow) == (None, "msg-1", "start")
    assert (again.turn_id, again.session_id, again.input_id, again.follow) == (
        first.turn_id,
        env.session_id,
        None,
        "subscribe",
    )
    assert [frame["type"] for frame in frames] == ["run_snapshot", "run_end"]
    assert (frames[0]["turn_id"], frames[-1]["status"]) == (str(first.turn_id), "completed")
    turns = await env.scalar(
        "SELECT count(*) FROM session_turns WHERE session_id = :s", s=env.session_id
    )
    assert turns == 1


async def test_retry_of_queued_message_replays_input_queued(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """注入活跃回合、还在排队的发言重复提交：返回与第一次同形的流（input_queued 带同一个 input_id 与
    client_input_id）；排队发言接口只列出一条，带 client_input_id，没传的为 null。"""
    seen = _prompt_hook(monkeypatch)
    first = await _send(env, env.session_id, "问题", None)
    queued = await _send(env, env.session_id, "补充一句", "msg-2")
    plain = await _send(env, env.session_id, "再补一句", None)
    again = await _send(env, env.session_id, "补充一句", "msg-2")
    frames = turn_follow.follow_execution(again, env.harness().detached_uow().read)
    queued_frame = await anext(frames)
    await frames.aclose()

    assert queued.input_id is not None and plain.input_id is not None
    assert (again.turn_id, again.input_id, again.client_input_id, again.follow) == (
        first.turn_id,
        queued.input_id,
        "msg-2",
        "start",
    )
    assert queued_frame == {
        "type": "input_queued",
        "session_id": env.session_id,
        "turn_id": str(first.turn_id),
        "input_id": queued.input_id,
        "client_input_id": "msg-2",
    }
    assert [(item["input_id"], item["client_input_id"]) for item in await _pending(env)] == [
        (queued.input_id, "msg-2"),
        (plain.input_id, None),
    ]
    assert [content for _, content in seen] == ["问题", "补充一句", "再补一句"]


async def test_retry_of_new_session_message_returns_the_same_session(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """新会话的首条发言重复提交（请求没有会话 ID，幂等范围是发起用户）：不再建会话、不再执行 hook，
    返回第一次建的会话与回合。"""
    seen = _prompt_hook(monkeypatch)
    before = await _sessions(env)

    first = await _send(env, None, "新会话第一句", "msg-new")
    again = await _send(env, None, "新会话第一句", "msg-new")

    after = await _sessions(env)
    assert len(after) == len(before) + 1
    assert (again.session_id, again.turn_id, again.follow) == (
        first.session_id,
        first.turn_id,
        "subscribe",
    )
    assert first.session_id != env.session_id
    assert seen == [(first.session_id, "新会话第一句")]
    assert len(await _client_inputs(env, "msg-new")) == 1


async def test_reusing_id_for_another_message_is_409_and_changes_nothing(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """同一 ID 用在正文不同、或会话不同的发言上：409「客户端发言ID已用于另一条发言」，不执行 hook、不入队。"""
    seen = _prompt_hook(monkeypatch)
    await _send(env, env.session_id, "原话", "msg-3")
    other = await _send(env, None, "另一个会话", None)

    with pytest.raises(AgentException) as changed_text:
        await _send(env, env.session_id, "改过的话", "msg-3")
    with pytest.raises(AgentException) as changed_session:
        await _send(env, other.session_id, "原话", "msg-3")

    for error in (changed_text.value, changed_session.value):
        assert (error.status_code, error.message, error.details) == (
            409,
            "客户端发言ID已用于另一条发言",
            {"client_input_id": "msg-3"},
        )
    assert [content for _, content in seen] == ["原话", "另一个会话"]
    (stored,) = await _client_inputs(env, "msg-3")
    assert (stored.session_id, stored.content) == (env.session_id, "原话")


def _admit_with_id(env: TeamPg, content: str, client_input_id: str) -> Any:
    def admit(sync_db: Any) -> Admission | ClientInputReplay:
        return SessionService(sync_db).admit_message(
            env.session_id,
            content,
            env.user_id,
            env.workspace_id,
            client_input_id=client_input_id,
        )

    return admit


async def _admit_with_id_alone(env: TeamPg, content: str, client_input_id: str) -> Any:
    async with env.sessions() as db:
        result = await db.run_sync(_admit_with_id(env, content, client_input_id))
        await db.commit()
    return result


async def test_concurrent_duplicates_enqueue_once(env) -> None:  # noqa: F811
    """两个相同请求的入队写并发（两条连接）：后到的插入等先到的提交，撞上唯一索引（按约束名识别）后不再入队，
    交回先入队的那条（它是新回合的起始消息）；只有一条输入、一个回合。"""
    async with env.sessions() as first:
        winner = await first.run_sync(_admit_with_id(env, "甲", "msg-race"))
        second = asyncio.create_task(_admit_with_id_alone(env, "甲", "msg-race"))
        await asyncio.sleep(BLOCKED_SECONDS)
        blocked = not second.done()
        await first.commit()
    loser = await asyncio.wait_for(second, LIMIT_SECONDS)

    (stored,) = await _client_inputs(env, "msg-race")
    assert blocked and isinstance(winner, Admission) and winner.input_id is None
    assert loser == ClientInputReplay(
        input_id=stored.id,
        client_input_id="msg-race",
        session_id=env.session_id,
        turn_id=winner.turn_id,
        started=True,
    )
    turns = await env.scalar(
        "SELECT count(*) FROM session_turns WHERE session_id = :s", s=env.session_id
    )
    assert turns == 1


async def test_concurrent_new_session_duplicates_leave_one_session(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """两个相同的新会话请求并发、都在对方入队之前读过（hook 里互等，模拟重试在第一次还在执行 hook 时到达）：
    各自建了会话、各自执行一次 hook；入队只成功一次，后到的一方撤回（软删除）自己先建的空会话，按先入队的那条
    返回，两个请求拿到同一个会话与回合。"""
    entered: list[int] = []
    both = asyncio.Event()

    async def hook(ctx: HookContext) -> HookOutcome:
        entered.append(ctx.session_id)
        if len(entered) == 2:
            both.set()
        await asyncio.wait_for(both.wait(), LIMIT_SECONDS)
        return HookOutcome()

    registry = HookRegistry()
    registry.register(HookEvent.USER_PROMPT_SUBMIT, hook)
    monkeypatch.setattr(hooks_module, "_registry", registry)
    before = await _sessions(env)

    one, two = await asyncio.wait_for(
        asyncio.gather(
            _send(env, None, "同一句", "msg-new-race"),
            _send(env, None, "同一句", "msg-new-race"),
        ),
        LIMIT_SECONDS,
    )

    created = [row for row in await _sessions(env) if row.id not in {r.id for r in before}]
    assert sorted(entered) == sorted(row.id for row in created)
    assert (one.session_id, one.turn_id) == (two.session_id, two.turn_id)
    assert {(row.id, row.is_deleted) for row in created} == {
        (one.session_id, False),
        *((row.id, True) for row in created if row.id != one.session_id),
    }
    assert len(created) == 2
    (stored,) = await _client_inputs(env, "msg-new-race")
    assert stored.session_id == one.session_id
    assert sorted(handle.follow for handle in (one, two)) == ["start", "subscribe"]


async def test_client_input_id_is_validated() -> None:
    """请求体的 client_input_id 可选；给了就必须是 1～64 个字母、数字、下划线或连字符（UUID 可用），否则 422。"""
    uuid_text = "0f8fad5b-d9cb-469f-a165-70867728950e"
    accepted = SessionSendMessageRequest.model_validate(
        {"content": "你好", "client_input_id": uuid_text}
    )
    assert accepted.client_input_id == uuid_text
    assert SessionSendMessageRequest.model_validate({"content": "你好"}).client_input_id is None
    for bad in ("", "a" * 65, "有中文", "带 空格", "-leading"):
        with pytest.raises(ValidationError):
            SessionSendMessageRequest.model_validate({"content": "你好", "client_input_id": bad})
