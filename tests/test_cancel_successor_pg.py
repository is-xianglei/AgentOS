"""停止与暂停点取消的响应带上后继回合 ID 的真实 PostgreSQL 回归（前端联调；P1 停止不停放队列）。

两个取消接口的收尾都在同一事务里为排队的发言建后继回合。修正前响应只有 session_status（有后继时为 running），前端不知道
接手排队发言的是哪个回合，只能再查 active-turn。现在响应带 successor_turn_id：收尾建了后继回合时是它的 ID（与库里认领那条
发言的回合一致），否则为 null；暂停点取消接口另带与停止接口一致的 session_status。原有字段不变。
覆盖收尾的三条路：本进程持有执行时由持有者收尾（finish_turn_execution）、跨进程或待认领时由取消脚本收尾（finish_turn_cancel）、
等人的回合与暂停点取消同一条收尾（_cancel）。经路由函数调用，响应按 JSON 形状比对。
team_pg 搭法：真实提交、结束物理删除。
"""

import asyncio
import uuid
from types import SimpleNamespace
from typing import Any

import pytest

from interaction import api as interaction_api
from session import api as session_api
from tests.fixtures.team_pg import TeamPg
from tests.test_input_queue_pg import (
    LIMIT_SECONDS,
    _admit,
    _calls,
    _Hang,
    _inputs,
    _launch,
    _ScriptedLLM,
    _settle,
    _text,
    env,  # noqa: F401  夹具：lead 回合真实执行
)
from tests.test_interaction_resume_pg import _Bash, _bash, _suspended
from tests.test_turn_stop_pg import _stop_service

pytestmark = pytest.mark.anyio


def _request() -> Any:
    return SimpleNamespace(state=SimpleNamespace(request_id="cancel-successor"))


async def _stop(env: TeamPg, turn_id: uuid.UUID) -> dict[str, Any]:
    """轮次取消接口（停止按钮），返回响应 data 的 JSON 形状。"""
    response = await session_api.cancel_turn_execution(
        env.session_id,
        turn_id,
        _request(),
        env.harness().detached_uow(),
        SimpleNamespace(id=env.user_id),  # type: ignore[arg-type]
        env.workspace_id,
        _stop_service(env),
    )
    return response["data"].model_dump(mode="json")


async def _cancel_suspension(env: TeamPg, turn_id: uuid.UUID) -> dict[str, Any]:
    """暂停点取消接口，返回响应 data 的 JSON 形状。"""
    suspension_id = await env.scalar(
        "SELECT id FROM runtime_suspensions WHERE turn_id = :t", t=turn_id
    )
    response = await interaction_api.cancel_interaction(
        env.session_id,
        suspension_id,
        _request(),
        env.harness().detached_uow(),
        SimpleNamespace(id=env.user_id),  # type: ignore[arg-type]
        env.workspace_id,
        _stop_service(env),
    )
    return response["data"].model_dump(mode="json")


async def _claimed_by(env: TeamPg, input_id: int) -> str:
    """库里认领这条发言的回合。"""
    (row,) = [row for row in await _inputs(env) if row.id == input_id]
    assert row.consumed_turn_id is not None
    return str(row.consumed_turn_id)


async def test_stop_running_turn_returns_successor_claiming_queued_input(env) -> None:  # noqa: F811
    """本进程执行中的回合有排队发言时停止：持有者收尾的同一事务建后继回合，响应的 successor_turn_id 就是它，
    与库里认领那条发言的回合一致，session_status 为 running。"""
    hang = _Hang()
    first_llm = _ScriptedLLM(hang)
    first = await _admit(env, "写一篇长文", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    queued = await _admit(env, "改成短文")
    assert queued.input_id is not None

    data = await _stop(env, first.turn_id)
    await _settle(env, _ScriptedLLM(_text("短文")))

    assert data == {
        "turn_id": str(first.turn_id),
        "status": "interrupted",
        "session_status": "running",
        "successor_turn_id": await _claimed_by(env, queued.input_id),
    }


async def test_stop_queued_turn_returns_successor_then_null(env) -> None:  # noqa: F811
    """还没被认领的回合有排队发言时停止：取消脚本建后继回合并在响应里给出它；接着停止这个后继（没有排队发言）
    响应为 null，会话回到 idle。"""
    first = await _admit(env, "问题")
    queued = await _admit(env, "补充一句")
    assert queued.turn_id == first.turn_id and queued.input_id is not None

    first_stop = await _stop(env, first.turn_id)
    successor = await _claimed_by(env, queued.input_id)
    second_stop = await _stop(env, uuid.UUID(successor))

    assert first_stop == {
        "turn_id": str(first.turn_id),
        "status": "interrupted",
        "session_status": "running",
        "successor_turn_id": successor,
    }
    assert successor != str(first.turn_id)
    assert second_stop == {
        "turn_id": successor,
        "status": "interrupted",
        "session_status": "idle",
        "successor_turn_id": None,
    }


async def test_stop_waiting_turn_returns_successor_claiming_queued_input(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """等审批期间排队的发言：停止与暂停点取消同一条收尾，响应给出同一事务建的后继回合。"""
    _Bash().install(monkeypatch, env)
    turn_id = await _suspended(env, _ScriptedLLM(_calls(_bash())))
    queued = await _admit(env, "算了，先看看目录")
    assert queued.input_id is not None

    data = await _stop(env, turn_id)
    await _settle(env, _ScriptedLLM(_text("目录里有 build")))

    assert data == {
        "turn_id": str(turn_id),
        "status": "interrupted",
        "session_status": "running",
        "successor_turn_id": await _claimed_by(env, queued.input_id),
    }


async def test_suspension_cancel_returns_session_status_and_successor(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """暂停点取消接口：原有暂停点字段不变，另带 session_status 与 successor_turn_id。有排队发言时给出后继回合
    （与库里认领那条发言的回合一致，会话 running）；没有时为 null（会话 idle）。"""
    _Bash().install(monkeypatch, env)
    first = await _suspended(env, _ScriptedLLM(_calls(_bash())))
    queued = await _admit(env, "换个目录")
    assert queued.input_id is not None
    with_queue = await _cancel_suspension(env, first)
    await _settle(env, _ScriptedLLM(_text("好的")))
    second = await _suspended(env, _ScriptedLLM(_calls(_bash("b2", "ls"))), "再清理一下")
    without_queue = await _cancel_suspension(env, second)

    assert list(with_queue) == [
        "id",
        "session_id",
        "turn_id",
        "status",
        "version",
        "resolved_at",
        "created_at",
        "updated_at",
        "session_status",
        "successor_turn_id",
    ]
    assert (with_queue["turn_id"], with_queue["status"]) == (str(first), "cancelled")
    assert (with_queue["session_status"], with_queue["successor_turn_id"]) == (
        "running",
        await _claimed_by(env, queued.input_id),
    )
    assert (without_queue["turn_id"], without_queue["status"]) == (str(second), "cancelled")
    assert (without_queue["session_status"], without_queue["successor_turn_id"]) == ("idle", None)
