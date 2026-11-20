"""排队发言的认领信号与读取的真实 PostgreSQL 回归（docs/short-transaction-design.md §8.2、§8.5、P3）。

P3：未认领的发言显示为排队中。前端拿到 input_queued.input_id 之后要能知道它何时被认领、对应哪条 user 消息，刷新后也要能还原
「排队中」：
- 轮次边界认领输入提交后，事件流里有一帧 input_claimed（会话、回合、入史的消息 ID、认领的输入 ID），它的 sequence 就是那条
  user 消息的 stream_offset（落库水位覆盖它，§13.2）；真实 reducer 把它折叠进快照（state.inputs）；
- 消息列表的 user 消息带 input_ids（起始发言也有）；
- 排队中（还没被认领）的发言经 GET /api/sessions/{session_id}/pending-inputs 读到，带负责它的回合；认领之后不再列出。
team_pg 搭法：真实提交、结束物理删除。
"""

from types import SimpleNamespace
from typing import Any

import pytest

from core.run_state import TurnState, fold_all
from harness.app.agent_service import ExecutionHandle
from interaction.schemas import UserQuestionResponsePayload
from session import api as session_api
from tests.fixtures.harness_factory import make_agent_runtime
from tests.fixtures.team_pg import TeamPg
from tests.test_input_queue_pg import (
    _ASK,
    _QUESTION,
    _admit,
    _calls,
    _echo,
    _events,
    _ScriptedLLM,
    _settle,
    _text,
    _turn,
    env,  # noqa: F401  夹具：lead 回合真实执行
)

pytestmark = pytest.mark.anyio


def _request() -> Any:
    return SimpleNamespace(state=SimpleNamespace(request_id="input-claim"))


async def _messages(env: TeamPg) -> list[Any]:  # noqa: F811
    """经消息列表接口读整个会话的消息。"""
    response = await session_api.list_messages(
        env.session_id,
        _request(),
        env.harness().detached_uow(),
        SimpleNamespace(id=env.user_id),  # type: ignore[arg-type]
        env.workspace_id,
    )
    return list(response["data"])


async def _pending(env: TeamPg) -> list[Any]:  # noqa: F811
    """经排队发言接口读会话里还没被认领的发言。"""
    response = await session_api.list_pending_inputs(
        env.session_id,
        _request(),
        env.harness().detached_uow(),
        SimpleNamespace(id=env.user_id),  # type: ignore[arg-type]
        env.workspace_id,
    )
    return list(response["data"])


def _claims(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [event for event in events if event["type"] == "input_claimed"]


async def test_boundary_claim_emits_input_claimed_and_messages_carry_input_ids(env) -> None:  # noqa: F811
    """执行中再发言：下一个轮次边界认领它入史，提交后发 input_claimed（sequence 即这条消息的 stream_offset）；
    消息列表的起始发言与认领进来的发言都带各自的输入 ID 与客户端发言ID，其余消息为空列表；快照折叠出同样的
    认领记录。"""
    injected: list[ExecutionHandle] = []

    async def before(call: int) -> None:
        if call == 1:
            injected.append(await _admit(env, "顺便看看上海", client_input_id="shanghai-1"))

    llm = _ScriptedLLM(_calls(_echo("e1", "北京")), _text("两地都晴"), before=before)
    first = await _admit(env, "北京天气怎么样", llm, client_input_id="beijing-1")
    await _settle(env, llm)

    (handle,) = injected
    assert handle.input_id is not None
    events = await _events(env, first.turn_id)
    (claim,) = _claims(events)
    messages = await _messages(env)
    users = [message for message in messages if message.role == "user"]
    assert [message.content for message in users] == ["北京天气怎么样", "顺便看看上海"]
    start_input = await env.scalar(
        "SELECT id FROM session_inputs WHERE consumed_message_id = :m", m=users[0].id
    )
    assert [message.input_ids for message in users] == [[start_input], [handle.input_id]]
    assert [message.client_input_ids for message in users] == [["beijing-1"], ["shanghai-1"]]
    assert {tuple(message.input_ids) for message in messages if message.role != "user"} == {()}
    assert {tuple(m.client_input_ids) for m in messages if m.role != "user"} == {()}
    assert claim["data"] == {
        "session_id": env.session_id,
        "turn_id": str(first.turn_id),
        "message_id": users[1].id,
        "input_ids": [handle.input_id],
        "client_input_ids": ["shanghai-1"],
    }
    assert claim["sequence"] == users[1].stream_offset
    state = fold_all(TurnState(), events)
    assert state.to_dict()["inputs"] == [
        {
            "message_id": users[1].id,
            "input_ids": [handle.input_id],
            "client_input_ids": ["shanghai-1"],
            "sequence": claim["sequence"],
        }
    ]


async def test_pending_inputs_list_queued_speech_until_claimed(env) -> None:  # noqa: F811
    """等待人工交互时发言排队：排队发言接口列出它与负责它的回合；决定之后同一回合在第一个轮次边界认领它，
    接口不再列出，事件流里有它的 input_claimed。"""
    llm = _ScriptedLLM(_calls(_ASK), _text("北京晴，上海也晴"))
    first = await _admit(env, "查天气", llm)
    await _settle(env, llm)
    queued = await _admit(env, "顺便看看上海")

    waiting = await _pending(env)
    request_id = await env.scalar(
        "SELECT id FROM interaction_requests WHERE session_id = :s", s=env.session_id
    )
    answer = UserQuestionResponsePayload(answers={_QUESTION: "北京"}).model_dump(
        mode="json", by_alias=True
    )
    runtime = make_agent_runtime(
        user_id=env.user_id, workspace_id=env.workspace_id, harness=env.harness(), llm=llm
    )
    await runtime.start_resume(env.session_id, request_id, "user_question", answer)
    await _settle(env, llm)

    assert (await _turn(env, first.turn_id)).status == "completed"
    assert [(item.input_id, item.turn_id, item.content) for item in waiting] == [
        (queued.input_id, first.turn_id, "顺便看看上海")
    ]
    assert waiting[0].session_id == env.session_id and waiting[0].created_at is not None
    assert await _pending(env) == []
    (claim,) = _claims(await _events(env, first.turn_id))
    assert claim["data"]["input_ids"] == [queued.input_id]
