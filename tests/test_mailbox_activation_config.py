"""用真实邮箱激活校验成员身份、工具边界及上下文失效，外部工具和模型使用替身。"""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService, AgentMcpBinding, AgentRuntimeConfig
from application.definition import RuntimeCapabilities
from application.runtime_service import ApplicationRuntimeService
from application.service import ApplicationService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.event_bus import NullStreamBus
from harness.app.ports import ScopedTools
from harness.app.subagent_catalog import build_teammate_spec
from harness.bootstrap import builtin_harness
from harness.domain.messages import UserMessage
from harness.domain.prompts.team import TEAM_LEAD, TEAM_POLICY
from harness.domain.roles.teammate import Teammate
from plan.models import SessionPlanRecord
from runtime.operations.activation import read_teammate_source
from session.contexts import require_context_kind
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    SessionContextRecord,
    SessionRecord,
    SessionTurnRecord,
)
from session.service import SessionService
from team.service import ActivationLaunch, TeamService
from team_definition.service import TeamDefinitionService, TeamLaunchRoster
from tests.test_mailbox_scope import _create_turn
from tests.test_team_roster_switch import _database

_TABLES = (SessionRecord, SessionTurnRecord, SessionContextRecord, SessionPlanRecord)
_MAILBOX = {"TeamList", "SendMessage", "ListMessages"}
_TASKS = {"TaskGet", "TaskList", "TaskCreate", "TaskUpdate"}
_BOUND = ("Write", "Read", "Skill", "SkillResource", "SkillRun", "read_artifact", "TaskCreate")


async def _start(
    db: AsyncSession, *, mode: str, temporary: bool,
) -> tuple[SessionTurnRecord, ActivationLaunch]:
    turn, state = await _create_turn(db, temporary=temporary)
    member = state.members[0]
    if mode == "review":
        member = state.members[-1]
        state = state.model_copy(update={"phase": "reviewing"})
        await SessionService(db).save_collaboration(turn.id, state)
    team = TeamService(db)
    jobs = [(member, UserMessage("仅限分工正文的测试材料"))]
    await team.assign_members(turn.session_id, turn.id, jobs, read_only=mode == "restricted")
    (run,) = await team.active_mailbox_runs(turn.id)
    if mode == "clarification":
        state = state.model_copy(update={"clarification_id": str(uuid4())})
        await SessionService(db).save_collaboration(turn.id, state)
    if mode == "plan":
        # 在排队之后进入计划模式，计划还没有正文。
        db.add(SessionPlanRecord(session_id=turn.session_id, entered_turn_id=turn.id))
    if mode in (APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND):
        kind = require_context_kind(mode)
        turn.context_id = uuid4()
        context = SessionContextRecord(
            id=turn.context_id, session_id=turn.session_id, kind=mode,
            target_kind=kind.target_kind, target_id=uuid4(),
        )
        db.add(context)
    await db.flush()
    activation = await team.start_queued_activation(run.activation_id)
    assert activation is not None
    return turn, activation


@pytest.fixture
def access(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    async def load_agent(workspace_id: UUID, agent_id: UUID) -> AgentRuntimeConfig:
        return AgentRuntimeConfig(
            agent_id=agent_id, system_prompt="按专业分工协作", model_name=None,
            tool_runtime_names=_BOUND, skill_ids=(uuid4(),), skill_names=("检查",),
            name="自建助手", description=None, mcp_bindings=(AgentMcpBinding("mcp:test"),),
        )

    authorize = AsyncMock()
    agent = AsyncMock(side_effect=load_agent)
    roster = AsyncMock(return_value=SimpleNamespace(members=("成员",)))
    monkeypatch.setattr(AuthorizationService, "require", authorize)
    monkeypatch.setattr(AgentDefinitionService, "get_runtime_config", agent)
    monkeypatch.setattr(AgentDefinitionService, "list_delegate_catalog", AsyncMock(return_value=()))
    monkeypatch.setattr(TeamDefinitionService, "require_launch_roster", roster)
    return SimpleNamespace(authorize=authorize, agent=agent, roster=roster)


@pytest.mark.parametrize(
    "mode",
    [
        "work", "restricted", "review", "clarification", "plan",
        APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND,
    ],
)
def test_assignment_preserves_mailbox_and_enforces_current_permissions(
    monkeypatch: pytest.MonkeyPatch, access: SimpleNamespace, mode: str,
) -> None:
    """实际运行器先应用负责人允许范围，再应用成员绑定与本轮只读要求。"""
    platform = builtin_harness()
    scoped = SimpleNamespace(
        name="mcp__test__write", source="mcp:test", policy=platform.tools.policy_for("TaskList"),
    )
    provider = SimpleNamespace(
        name="mcp", list_tools=AsyncMock(return_value=ScopedTools(tools=(scoped,))),
    )
    harness = replace(platform, scoped_tools=(provider,))
    model = SimpleNamespace(model="test")
    memory = SimpleNamespace(inherited=AsyncMock(return_value=None))
    draft = AsyncMock()
    source = AsyncMock()
    application = AsyncMock()
    inputs = AsyncMock(return_value=[])
    monkeypatch.setattr(ApplicationRuntimeService, "resolve", application)
    monkeypatch.setattr(SessionService, "application_inputs", inputs)
    monkeypatch.setattr(ApplicationService, "get_development_context", draft)
    monkeypatch.setattr(ApplicationService, "get_development_source", source)
    latest = AsyncMock(return_value=uuid4())
    monkeypatch.setattr(SessionService, "latest_turn_id", latest)

    async def run() -> None:
        async with _database(*_TABLES) as sessions:
            async with sessions.begin() as db:
                turn, activation = await _start(db, mode=mode, temporary=mode != "work")
                if mode == APPLICATION_RUNTIME_KIND:
                    context = await db.get(SessionContextRecord, turn.context_id)
                    application.return_value = SimpleNamespace(
                        mode="production", application_id=uuid4(), build_id=uuid4(),
                        application_version_id=context.target_id, capabilities=RuntimeCapabilities(),
                    )
            async with sessions.begin() as db:
                runtime = harness.agent_runtime(
                    user_id=turn.user_id, workspace_id=turn.workspace_id, llm=model,
                )
                launch = await runtime.teammate_launch(
                    db, turn.session_id, None, agent_id=activation.agent_id, activation=activation,
                )
                config = runtime.configuration
                assert config.gateway.registry.names == config.tools.names
                assert config.tools.names >= _MAILBOX
                forbidden = {"Agent", "TeamCreate", "TeamSpawn", "TeamDelegate", "TeamWait"}
                assert config.tools.names.isdisjoint(forbidden)
                assert config.team_roster is None and config.delegate_catalog is None
                # 成员的通信说明由 Teammate 角色提供，不能继承负责人的分工或整合指令。
                assert TEAM_LEAD not in (config.context_prompt or "")
                assert launch.parent_turn_id == turn.id
                latest.assert_not_awaited()
                assert launch.spec.agent_id == activation.agent_id
                access.agent.assert_awaited_once_with(turn.workspace_id, activation.agent_id)
                team_id = UUID(turn.execution_target["id"])
                roster = TeamLaunchRoster.read_snapshot(team_id, turn.execution_target)
                assert roster is not None
                access.roster.assert_awaited_once_with(
                    team_id, turn.workspace_id, snapshot=roster.members,
                )
                owner = turn.workspace_id, turn.user_id
                checks = [
                    call(*owner, Permission.SESSION_WRITE),
                    call(*owner, Permission.TEAM_DEFINITION_READ),
                ]
                if mode == APPLICATION_DEVELOPMENT_KIND:
                    checks.append(call(*owner, Permission.APPLICATION_READ))
                    assert "application_save_draft" in config.tools.names
                    context = await db.get(SessionContextRecord, turn.context_id)
                    draft.assert_awaited_once_with(*owner, None, context.target_id, lock=False)
                    source.assert_not_awaited()
                elif mode == APPLICATION_RUNTIME_KIND:
                    application.assert_awaited_once_with(*owner, turn.session_id)
                    inputs.assert_awaited_once_with(
                        turn.session_id, turn.id, turn.user_id, turn.workspace_id,
                    )
                    assert "application_runtime_get_page_context" in config.tools.names
                    draft.assert_not_awaited()
                assert access.authorize.await_args_list == checks
                runner = harness.subagent_runner(bus=NullStreamBus(), db=db, llm=model, memory=memory)
                plan = await runner.prepare_activation(turn.session_id, launch)
                assert memory.inherited.await_args.args[1].turn_id == turn.id
                tools = plan.tool_registry.names
                assert tools.isdisjoint(_TASKS)
                expected = _MAILBOX | {"Skill", "SkillResource", "read_artifact"}
                role = Teammate(
                    launch.spec, turn.session_id, activation.member_name, "本轮成员", coordinated=True,
                )
                prompt = role.instruction()
                assert "开发团队" in prompt and activation.member_name in prompt
                assert TEAM_POLICY in prompt and TEAM_LEAD not in prompt
                assert "SendMessage" in prompt and "TeamDelegate" not in prompt
                assert "Mailbox" in prompt and "按专业分工协作" in prompt
                assert "仅限分工正文的测试材料" not in prompt
                if mode == "work":
                    assert tools == expected | {"Read", "Write", "SkillRun", scoped.name}
                    assert launch.scoped.visible == {scoped.name}
                    assert "本次任务只读" not in prompt
                else:
                    assert tools == expected
                    assert launch.scoped is None and "本次任务只读" in prompt
                if mode == "review":
                    assert "审查通过" in prompt and "需修复" in prompt

    asyncio.run(run())


def test_ordinary_activation_keeps_resident_identity_and_tasks(access: SimpleNamespace) -> None:
    """同名普通队友仍继承会话默认团队和最近一次记忆，也能认领原有待办。"""
    async def run() -> None:
        async with _database(*_TABLES) as sessions, sessions.begin() as db:
            turn, scoped = await _start(db, mode="restricted", temporary=True)
            team = TeamService(db)
            delivery = await team.send(
                turn.session_id, sender="lead", recipient=scoped.member_name,
                content="常驻团队工作", message_type="message",
            )
            (wake,) = delivery.wake
            activation = await team.start_queued_activation(wake.run_id)
            assert activation is not None and activation.member_id != scoped.member_id
            source = await read_teammate_source(
                db, turn.session_id, turn.workspace_id, activation.agent_id, activation=activation,
            )
            assert source.assignment is None and source.latest_turn_id == turn.id
            assert source.session.team_definition_id != UUID(turn.execution_target["id"])
            assert not source.read_only and not source.session.temporary
            access.roster.assert_not_awaited()
            spec = build_teammate_spec(source.agent)
            assert "TaskUpdate" in spec.allowed_tools
            member = Teammate(spec, turn.session_id, activation.member_name, "常驻")
            assert "认领本会话的待办任务" in member.instruction()

    asyncio.run(run())


def test_stale_mailbox_launch_cannot_load_member_config(access: SimpleNamespace) -> None:
    """旧激活串用、执行权限撤回、名单不匹配或当前上下文变化时均不读取 Agent 配置。"""
    async def run() -> None:
        async with _database(*_TABLES) as sessions, sessions.begin() as db:
            turn, activation = await _start(db, mode="restricted", temporary=True)
            arguments = (db, turn.session_id, turn.workspace_id, activation.agent_id)
            wrong = (
                replace(activation, turn_id=uuid4()),
                replace(activation, assignment_id=uuid4()),
                replace(activation, member_name="接口"),
                replace(activation, read_only=False),
            )
            for forged in wrong:
                with pytest.raises(AgentException) as mismatch:
                    await read_teammate_source(*arguments, activation=forged)
                assert mismatch.value.status_code == 409
            with pytest.raises(AgentException) as mismatch:
                await read_teammate_source(
                    db, turn.session_id, uuid4(), activation.agent_id, activation=activation,
                )
            assert mismatch.value.status_code == 409
            access.authorize.assert_not_awaited()
            access.authorize.side_effect = AgentException.message("已撤销执行权限", status_code=403)
            with pytest.raises(AgentException) as denied:
                await read_teammate_source(*arguments, activation=activation)
            assert denied.value.status_code == 403
            access.authorize.side_effect = None
            original = dict(turn.execution_target)
            members = [dict(member) for member in original["members"]]
            members[0]["agent_id"] = str(uuid4())
            turn.execution_target = {**original, "members": members}
            await db.flush()
            with pytest.raises(AgentException) as replaced:
                await read_teammate_source(*arguments, activation=activation)
            assert replaced.value.status_code == 409 and "名单" in replaced.value.message
            turn.execution_target = original
            turn.context_id = uuid4()
            await db.flush()
            with pytest.raises(AgentException) as stale:
                await read_teammate_source(*arguments, activation=activation)
            assert stale.value.status_code == 409 and "上下文" in stale.value.message
            access.agent.assert_not_awaited()

    asyncio.run(run())
