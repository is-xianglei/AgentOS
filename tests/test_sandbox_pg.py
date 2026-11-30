"""会话沙箱的真实 PostgreSQL 回归（docs/sandbox-design.md 7.2、9、10.5、14.4 节）。

team_pg 搭法（真实提交、结束物理删除），沙箱用内存替身驱动（tests/fixtures/fake_sandbox_driver.py）：
- 绑定：并发获取只建一台；创建期限过期后被接管，原创建者按令牌绑定失败；工作区配额；沙箱丢失后重建并提醒模型。
- 命令：同一次工具调用重放沿用同一条命令，不再启动；lead 回合里的 Bash 超过等待窗口转后台，看护进程写终态后
  完成通知作为第三种输入唤醒 lead（自动回合），通知正文进入下一次模型调用。
- 释放与对账：删除会话写销毁 outbox，维护循环销毁沙箱；清单里的孤儿进 outbox，存活行的沙箱不在了转 lost。
"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from core.config import settings
from core.event_bus import NullStreamBus
from harness.adapters.tools.builtin.bash import BashTool
from harness.app.sandbox import SessionSandboxes
from harness.app.sandbox_port import SandboxCallScope
from harness.domain.messages import ToolCall
from harness.domain.sandbox import (
    CommandState,
    EgressPolicy,
    SandboxCapacityExceeded,
    SandboxSpec,
)
from harness.domain.tool import ShellAccess, ToolCaller
from runtime.command_watch import SandboxMaintenance
from sandbox.service import CreationRequest, bind_created_sandbox, claim_sandbox_creation
from session.models import SessionRecord
from session.service import delete_session
from tests.fixtures.fake_sandbox_driver import FakeResult, fake_sandbox_config
from tests.fixtures.team_pg import TeamPg, team_pg_env
from tests.test_input_queue_pg import _admit, _calls, _ScriptedLLM, _settle, _text
from workspace.models import WorkspaceMemberRecord

pytestmark = pytest.mark.anyio


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    """lead 回合真的在后台执行；召回与记忆写入关闭；用户是工作区的正式成员；Bash 不需要审批（本文件不测审批）。"""
    async for value in team_pg_env(monkeypatch, run_leads=True):
        monkeypatch.setattr(settings, "memory_recall_rollout_percent", 0)
        monkeypatch.setattr(settings, "memory_extraction_enabled", False)
        monkeypatch.setattr(BashTool, "policy", replace(BashTool.policy, requires_approval=False))
        async with value.sessions() as db:
            db.add(
                WorkspaceMemberRecord(
                    workspace_id=value.workspace_id,
                    user_id=value.user_id,
                    role="owner",
                    joined_at=datetime.now(UTC),
                )
            )
            await db.commit()
        yield value


def _access(env: TeamPg, **config: Any) -> SessionSandboxes:
    """本用例的沙箱入口：替身驱动是 env 的，配置可按项覆盖。"""
    harness = env.harness(sandbox_config=lambda: fake_sandbox_config(**config))
    return harness.sandbox_access()


def _maintenance(env: TeamPg) -> SandboxMaintenance:
    harness = env.harness()
    return SandboxMaintenance(
        sandboxes=harness.sandbox_access(),
        detached=harness.detached_uow(),
        requests=harness.request_uow(),
        owner=lambda: "watcher-test",
        poll_seconds=1,
        lease_seconds=30,
    )


async def _new_session(env: TeamPg) -> int:
    async with env.sessions() as db:
        record = SessionRecord(title="第二个", user_id=env.user_id, workspace_id=env.workspace_id)
        db.add(record)
        await db.flush()
        session_id = record.id
        await db.commit()
    env.extra_sessions.add(session_id)
    return session_id


async def _sandboxes(env: TeamPg, session_id: int | None = None) -> list[Any]:
    return await env.rows(
        "SELECT id, state, external_id FROM sandboxes WHERE session_id = :s ORDER BY id",
        s=session_id or env.session_id,
    )


def _creates(env: TeamPg) -> list[str]:
    return [target for op, target in env.sandbox_driver.calls if op == "create"]


# ---------- 绑定 ----------


async def test_concurrent_acquire_creates_one_sandbox(env) -> None:
    """同一会话并发获取：一方认领创建，另一方等它建完后复用，只建一台。"""
    access = _access(env)

    first, second = await asyncio.gather(
        access.acquire(env.session_id, env.workspace_id, env.user_id),
        access.acquire(env.session_id, env.workspace_id, env.user_id),
    )

    assert first.row_id == second.row_id
    assert first.ref.external_id == second.ref.external_id
    assert len(_creates(env)) == 1
    assert [(row.state, row.external_id) for row in await _sandboxes(env)] == [
        ("active", first.ref.external_id)
    ]


async def test_expired_claim_is_taken_over_and_late_binder_loses(env) -> None:
    """创建期限过期：下一次获取换令牌接管并建成；原创建者按旧令牌绑定失败（它应销毁自己建的那台）。"""
    access = _access(env)
    request = CreationRequest(
        session_id=env.session_id,
        workspace_id=env.workspace_id,
        user_id=env.user_id,
        driver="fake",
        template_ref="tpl-test",
        spec_hash="0" * 64,
        deadline_seconds=120,
        max_per_workspace=50,
    )
    stale = await env.harness().detached_uow().write(claim_sandbox_creation, request)
    async with env.engine.begin() as conn:
        await conn.exec_driver_sql(
            "UPDATE sandboxes SET creation_deadline = now() - interval '1 second' WHERE id = %s",
            (stale.binding.row_id,),
        )

    bound = await access.acquire(env.session_id, env.workspace_id, env.user_id)
    late = await env.harness().detached_uow().write(
        bind_created_sandbox, stale.binding.row_id, stale.token, "late-vm", None
    )

    assert stale.kind == "create"
    assert bound.row_id == stale.binding.row_id
    assert late is False
    assert [(row.state, row.external_id) for row in await _sandboxes(env)] == [
        ("active", bound.ref.external_id)
    ]


async def test_workspace_quota_rejects_extra_sandbox(env) -> None:
    access = _access(env, max_per_workspace=1)
    other = await _new_session(env)
    await access.acquire(env.session_id, env.workspace_id, env.user_id)

    with pytest.raises(SandboxCapacityExceeded):
        await access.acquire(other, env.workspace_id, env.user_id)

    assert await _sandboxes(env, other) == []


async def test_lost_sandbox_is_recreated_with_reset_notice(env) -> None:
    """驱动确认沙箱不在了：行转 lost，同一次获取接着建新的一台，并带上给模型的提醒。"""
    access = _access(env)
    first = await access.acquire(env.session_id, env.workspace_id, env.user_id)
    env.sandbox_driver.drop(first.ref.external_id)

    second = await access.acquire(env.session_id, env.workspace_id, env.user_id)

    assert second.reset_notice is not None and "已丢失并重建" in second.reset_notice
    assert second.row_id != first.row_id
    assert [row.state for row in await _sandboxes(env)] == ["lost", "active"]


# ---------- 命令 ----------


async def test_replayed_call_reuses_command_and_does_not_start_again(env) -> None:
    """同一次工具调用（账本键相同）再执行：命令 ID 相同，账本里已结束就直接交回结果，沙箱里不再启动。"""
    env.sandbox_driver.results["echo hi"] = FakeResult(stdout="hi\n")
    harness = env.harness()
    call = ToolCaller.lead(uuid4()).key("tool-1")
    scope = SandboxCallScope(
        session_id=env.session_id,
        workspace_id=env.workspace_id,
        user_id=env.user_id,
        profile="lead",
        access=ShellAccess.FULL,
        tmp_root=None,
        uow=harness.unit_of_work(NullStreamBus()),
        fence=None,
        call=call,
    )

    first = await harness.sandbox_access().for_call(scope).run_command(
        "echo hi", cwd=None, timeout_seconds=None, background=False
    )
    again = await harness.sandbox_access().for_call(scope).run_command(
        "echo hi", cwd=None, timeout_seconds=None, background=False
    )

    assert first.command_id == again.command_id
    assert (again.state, again.exit_code, again.stdout) == (CommandState.EXITED, 0, "hi\n")
    starts = [target for op, target in env.sandbox_driver.calls if op == "start"]
    assert starts == [str(first.command_id)]
    rows = await env.rows("SELECT state, recipient FROM sandbox_commands WHERE session_id = :s", s=env.session_id)
    assert [(row.state, row.recipient) for row in rows] == [("exited", "lead")]


async def test_background_bash_completion_wakes_lead_with_notice(env) -> None:
    """Bash 超过等待窗口转后台，回合照常结束；看护进程写终态后完成通知唤醒 lead 起自动回合，通知正文进入模型上下文。"""
    env.sandbox_driver.results["make build"] = FakeResult(stdout="构建完成\n", hold=True)
    bash = ToolCall(id="b1", tool_name="Bash", arguments={"command": "make build"})
    llm = _ScriptedLLM(_calls(bash), _text("已在后台构建"), _text("构建好了"))

    first = await _admit(env, "帮我构建", llm)
    await _settle(env, llm)
    command = await env.scalar(
        "SELECT id FROM sandbox_commands WHERE session_id = :s", s=env.session_id
    )
    env.sandbox_driver.release(command)
    claimed = await _maintenance(env).watch_once()
    await _settle(env, llm)

    tool_result = await env.scalar(
        "SELECT content FROM session_messages WHERE turn_id = :t AND role = 'tool'",
        t=first.turn_id,
    )
    assert "[已转后台]" in tool_result["output"]
    assert claimed == 1
    row = (await env.rows(
        "SELECT state, background, notice_state, stdout_tail FROM sandbox_commands WHERE id = :c",
        c=command,
    ))[0]
    assert (row.state, row.background, row.notice_state, row.stdout_tail) == (
        "exited",
        True,
        "consumed",
        "构建完成\n",
    )
    turns = await env.rows(
        "SELECT id, origin, status FROM session_turns WHERE session_id = :s ORDER BY created_at",
        s=env.session_id,
    )
    assert [(turn.origin, turn.status) for turn in turns] == [
        ("user", "completed"),
        ("team", "completed"),
    ]
    notice = str(llm.contexts[-1].messages[-1])
    assert f'<command-finished id="{command}" state="exited" exit_code="0">' in notice
    assert "构建完成" in notice


# ---------- 释放与对账 ----------


async def test_session_delete_releases_sandbox_through_outbox(env) -> None:
    access = _access(env)
    bound = await access.acquire(env.session_id, env.workspace_id, env.user_id)

    await env.harness().detached_uow().write(
        delete_session, env.session_id, env.user_id, env.workspace_id
    )
    done = await _maintenance(env).release_once()

    assert [row.state for row in await _sandboxes(env)] == ["released"]
    assert done == 1
    assert ("destroy", bound.ref.external_id) in env.sandbox_driver.calls
    outbox = await env.rows(
        "SELECT kind, done_at FROM sandbox_releases WHERE sandbox_id = :r", r=bound.row_id
    )
    assert [(item.kind, item.done_at is not None) for item in outbox] == [
        ("destroy_sandbox", True)
    ]


async def test_reconcile_queues_orphans_and_marks_missing_sandboxes_lost(env) -> None:
    """清单里带本部署标签、却不在存活行里的沙箱进 outbox；存活行的沙箱清单里没有、resume 确认不在的转 lost。"""
    access = _access(env)
    bound = await access.acquire(env.session_id, env.workspace_id, env.user_id)
    orphan = await env.sandbox_driver.create(
        SandboxSpec(
            template_ref="tpl-test",
            idle_pause_seconds=900,
            egress=EgressPolicy(allow_internet=False),
            labels=(("agentos-deployment", "test"), ("agentos-sandbox-row", "999999999")),
        )
    )
    env.sandbox_driver.drop(bound.ref.external_id)
    try:
        await _maintenance(env).reconcile_once()

        queued = await env.rows(
            "SELECT kind FROM sandbox_releases WHERE external_id = :e AND sandbox_id IS NULL",
            e=orphan.external_id,
        )
        assert [item.kind for item in queued] == ["destroy_sandbox"]
        assert [row.state for row in await _sandboxes(env)] == ["lost"]
    finally:
        async with env.engine.begin() as conn:
            await conn.exec_driver_sql(
                "DELETE FROM sandbox_releases WHERE external_id = %s", (orphan.external_id,)
            )


async def test_host_driver_runs_real_commands_through_orchestration(env, tmp_path) -> None:
    """真实命令助手（host 驱动）走完整编排：前台命令拿到输出；超窗的转后台，看护进程等它结束后写终态。"""
    from harness.adapters.sandbox.host.driver import HostSandboxDriver

    driver = HostSandboxDriver(tmp_path, log_max_bytes=1024 * 1024)
    harness = env.harness(
        sandbox_driver=lambda: driver,
        sandbox_config=lambda: fake_sandbox_config(bash_yield_seconds=1),
    )

    def scope(tool_use_id: str) -> SandboxCallScope:
        return SandboxCallScope(
            session_id=env.session_id,
            workspace_id=env.workspace_id,
            user_id=env.user_id,
            profile="lead",
            access=ShellAccess.FULL,
            tmp_root=None,
            uow=harness.unit_of_work(NullStreamBus()),
            fence=None,
            call=ToolCaller.lead(uuid4()).key(tool_use_id),
        )

    access = harness.sandbox_access()
    written = await access.for_call(scope("w")).write_file("notes/a.txt", "第一行\n".encode())
    quick = await access.for_call(scope("q")).run_command(
        "cat notes/a.txt; echo 出错 >&2; exit 2", cwd=None, timeout_seconds=None, background=False
    )
    slow = await access.for_call(scope("s")).run_command(
        "sleep 2; echo 结束了", cwd=None, timeout_seconds=None, background=False
    )
    maintenance = SandboxMaintenance(
        sandboxes=access,
        detached=harness.detached_uow(),
        requests=harness.request_uow(),
        owner=lambda: "watcher-host",
        poll_seconds=1,
        lease_seconds=30,
    )
    for _ in range(40):
        await maintenance.watch_once()
        row = (await env.rows(
            "SELECT state, stdout_tail, notice_state FROM sandbox_commands WHERE id = :c",
            c=slow.command_id,
        ))[0]
        if row.state != "running":
            break
        await asyncio.sleep(0.25)

    assert written.endswith("/workspace/notes/a.txt")
    assert (quick.state, quick.exit_code, quick.stdout, quick.stderr) == (
        CommandState.EXITED,
        2,
        "第一行\n",
        "出错\n",
    )
    assert (slow.state, slow.background) == (CommandState.RUNNING, True)
    assert (row.state, row.stdout_tail) == ("exited", "结束了\n")
    # 通知已置待认领，并经入队握手交给会话的 lead（本用例不跑那个回合）。
    assert row.notice_state in ("pending", "consumed")
