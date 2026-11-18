"""团队运行时的端到端接线（真实 PostgreSQL，数据真实提交，结束物理删除）。

模型用替身、其余走真实实现：派生与投递建待认领的激活并交出唤醒提示，调度器认领后作为后台执行启动，
队友跑完转空闲、给 lead 的空闲通知经入队握手建 queued 回合，调度器认领起自动回合；周期数用尽时交给确定性 ID 的
后继激活；运行边界解析失败按激活失败收尾；激活与 lead 回合的提示丢了都由调度器轮询补上；激活的 run_end 写在
激活自己的事件流里，会话团队流收到通知。
"""

from collections.abc import AsyncIterator
from typing import Any

import pytest

from core.errors import AgentException
from core.event_bus import NullStreamBus
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.app.agent_service import ExecutionHandle
from harness.adapters.tools.builtin.team import (
    SendMessageInput,
    SendMessageTool,
    TeamSpawnInput,
    TeamSpawnTool,
)
from harness.domain.roles.subagent import AgentType
from harness.domain.tool import ToolContext
from runtime import teammate as teammate_module
from runtime.subagent import TeammateLaunch
from runtime.team import team_stream_key
from session.service import TurnClaim
from team.service import TeamService, successor_activation_id
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import TeamPg, apply_tool, member_activation, team_pg_env

pytestmark = pytest.mark.anyio


class _ScriptedLLM:
    """模型替身：按脚本依次给出文本答复；before 是每次调用前要做的事（如另起事务投递消息）。"""

    provider = "anthropic"
    model = "claude-team"

    def __init__(self, *texts: str, before: Any = None) -> None:
        self._texts = list(texts)
        self._before = before
        self.calls = 0

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.calls += 1
        if self._before is not None:
            await self._before(self.calls)
        text = self._texts.pop(0) if self._texts else "完成了"
        yield ModelStreamEvent(
            ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text=text, stop_reason="end_turn"),
        )


class _FailingLead:
    """lead 运行时替身：运行边界解析失败（如极速模式）。"""

    async def teammate_launch(
        self, session_id: int, agent_type: AgentType | None, *, agent_id: int | None = None
    ) -> TeammateLaunch:
        raise AgentException.message("极速模式不能运行团队成员")

    async def launch_turn(self, claim: TurnClaim) -> ExecutionHandle:
        """失败通知建出的 lead 回合：认领之后不真的跑。"""
        return ExecutionHandle(claim.turn_id, claim.session_id, 0, "0-0")


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    async for value in team_pg_env(monkeypatch):
        yield value


def _lead_ctx(env: TeamPg) -> ToolContext:
    return ToolContext(
        session_id=env.session_id,
        principal_name="lead",
        profile="lead",
        user_id=env.user_id,
        workspace_id=env.workspace_id,
    )


async def _spawn(env: TeamPg, name: str = "writer") -> None:
    """lead 的 TeamSpawn：事务型工具在属于 lead 执行、不带围栏的工作单元里提交，唤醒提示交给调度器。"""
    uow = env.harness().unit_of_work(NullStreamBus())
    args = TeamSpawnInput(name=name, role="写手", prompt="写一段问候语")
    await uow.write(None, apply_tool, TeamSpawnTool(), args, _lead_ctx(env))


async def _activation_rows(env: TeamPg) -> list[Any]:
    return await env.rows(
        "SELECT a.id, a.status, a.end_reason, a.lease_owner, a.attempt, a.error_message "
        "FROM team_activations a WHERE a.session_id = :s ORDER BY a.created_at",
        s=env.session_id,
    )


async def _member_status(env: TeamPg, name: str = "writer") -> str:
    return await env.scalar(
        "SELECT status FROM team_members WHERE session_id = :s AND name = :n",
        s=env.session_id,
        n=name,
    )


async def test_spawn_hint_launches_activation_then_member_idles_and_lead_is_woken(env) -> None:
    llm = _ScriptedLLM("问候语写好了")
    runtime = env.team_runtime(llm)

    await _spawn(env)
    queued = await member_activation(env, "writer")
    await env.settle(runtime)

    ((activation_id, status, end_reason, lease_owner, attempt, _),) = await _activation_rows(env)
    assert activation_id == queued
    assert (status, end_reason, lease_owner, attempt) == ("completed", "completed", None, 1)
    assert await _member_status(env) == "idle"
    # 激活的 run_end 写在激活自己的事件流里。
    events = [event for _, event in (await env.store.capture(str(activation_id))).entries]
    assert events[0]["type"] == "run_started"
    assert (events[-1]["type"], events[-1]["status"]) == ("run_end", "completed")
    team_stream = await env.store.capture(team_stream_key(env.session_id))
    notices = [event for _, event in team_stream.entries]
    assert [(n["type"], n.get("member")) for n in notices] == [
        ("team_activation", "writer"),
        ("team_lead_turn", None),
    ]
    # 空闲通知入队：lead 空闲，建了 queued 自动回合，调度器认领启动。
    assert len(env.lead_turns) == 1


async def test_last_cycle_with_unread_hands_over_to_successor(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """单次激活的周期数用尽（这里设为 1）时还有 lead 的未读：交给确定性 ID 的后继激活，同一成员接着干。"""
    monkeypatch.setattr(teammate_module, "TEAMMATE_MAX_CYCLES_PER_ACTIVATION", 1)

    async def lead_sends_more(call: int) -> None:
        if call == 1:
            async with env.sessions() as db:
                await RunSyncProxy(db, TeamService).send(
                    env.session_id,
                    sender="lead",
                    recipient="writer",
                    content="再补一句",
                    message_type="message",
                )
                await db.commit()

    runtime = env.team_runtime(_ScriptedLLM("第一段", "第二段", before=lead_sends_more))

    await _spawn(env)
    await env.settle(runtime)

    first, second = await _activation_rows(env)
    assert second.id == successor_activation_id(first.id)
    assert [(row.status, row.end_reason) for row in (first, second)] == [
        ("completed", "completed"),
        ("completed", "completed"),
    ]
    assert await _member_status(env) == "idle"


async def test_launch_resolution_failure_fails_activation_and_notifies_lead(env) -> None:
    runtime = env.team_runtime(
        _ScriptedLLM(), lead=lambda db, user_id, workspace_id: _FailingLead()
    )

    await _spawn(env)
    await env.settle(runtime)

    ((_, status, end_reason, _, _, error),) = await _activation_rows(env)
    assert (status, end_reason, error) == ("failed", "failed", "极速模式不能运行团队成员")
    assert await _member_status(env) == "idle"
    mails = await env.rows(
        "SELECT content FROM team_messages WHERE session_id = :s AND recipient = 'lead'",
        s=env.session_id,
    )
    assert [row.content for row in mails] == ["[运行失败] 极速模式不能运行团队成员"]


async def test_lost_hint_is_picked_up_by_polling(env) -> None:
    """投递提交了但提示丢了（如进程在提交后崩溃）：待认领的激活由调度器下一轮轮询认领。"""
    runtime = env.team_runtime(_ScriptedLLM("好的"))
    async with env.sessions() as db:
        await RunSyncProxy(db, TeamService).spawn_member(
            env.session_id,
            name="writer",
            role="写手",
            prompt="写",
            agent_type="general-purpose",
            creator_type="agent",
            creator_id="lead",
        )
        await db.commit()

    await env.settle(runtime)

    ((_, status, _, _, _, _),) = await _activation_rows(env)
    assert status == "completed"


async def test_lost_lead_hint_is_picked_up_by_polling(env) -> None:
    """给 lead 的通知与 queued 回合同一事务提交，提示丢了（没交给调度器）：下一轮轮询认领这个回合。"""
    runtime = env.team_runtime(_ScriptedLLM())
    async with env.sessions() as db:
        await RunSyncProxy(db, TeamService).notify_lead(env.session_id, "writer", "早先的结论")
        await db.commit()
    (queued,) = await env.rows(
        "SELECT id, status, origin FROM session_turns WHERE session_id = :s", s=env.session_id
    )
    assert (queued.status, queued.origin) == ("queued", "team")

    await env.settle(runtime)

    assert env.lead_turns == [queued.id]


async def test_send_message_tool_from_lead_creates_one_queued_activation(env) -> None:
    """成员已有待认领的激活时，再发消息不另建激活（写者槽每成员至多一个）。"""
    await _spawn(env)
    uow = env.harness().unit_of_work(NullStreamBus())
    args = SendMessageInput(sender="lead", recipient="writer", content="先别动")
    await uow.write(None, apply_tool, SendMessageTool(), args, _lead_ctx(env))

    rows = await _activation_rows(env)
    assert [(row.status, row.attempt) for row in rows] == [("queued", 0)]

