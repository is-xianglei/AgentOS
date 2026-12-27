"""经真实请求和 PostgreSQL 验证默认执行对象、单次委派、入队与历史回放。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateTable

from agent.service import AgentDefinitionService
from api import deps
from application.runtime_service import ApplicationRuntimeService
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from authorization.service import AuthorizationService
from core.config import settings
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from database.engine import connect_args
from harness.app.agent_service import AgentService, ExecutionHandle
from harness.bootstrap import builtin_harness
from harness.domain.collaboration import Assignment, Collaboration
from harness.domain.execution import ExecutionTarget
from harness.domain.tool import ToolCaller
from interaction.service import InteractionService
from model_service.service import ModelService
from runtime import agent, execution
from runtime.workflow import member_call
from sandbox.models import SandboxCommandRecord
from session import api
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionSnapshot,
    SessionTurnRecord,
)
from session.schemas import SessionSendMessageRequest
from session.service import SessionService
from team.models import (
    SubAgentRunRecord,
    TeamActivationRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRecord,
    TeamRequestRecord,
)
from team.service import TeamService
from team_definition.service import TeamDefinitionService, TeamLaunchRoster, TeamRosterMember
from tools.models import ToolCallRecord
from tools.service import ToolService
from workflow.service import WorkflowService
from workspace.service import WorkspaceService

USER, WORKSPACE, VERSION = uuid4(), uuid4(), uuid4()
TEAM = ExecutionTarget("team", uuid4())
AGENT = ExecutionTarget("agent", uuid4())
WORKFLOW = ExecutionTarget("workflow", uuid4())
ROSTER = TeamLaunchRoster(TEAM.id, "开发团队", (TeamRosterMember("开发者", "实现", AGENT.id),))
TARGET_PERMISSIONS = (
    (AGENT, Permission.AGENT_READ),
    (TEAM, Permission.TEAM_DEFINITION_READ),
    (WORKFLOW, Permission.WORKFLOW_READ),
)


@asynccontextmanager
async def _connection() -> AsyncIterator[AsyncConnection]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection:
            await connection.execution_options(schema_translate_map={"runtime": "pg_temp"})
            yield connection
    finally:
        await engine.dispose()


@asynccontextmanager
async def _client(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[AsyncClient, SessionService, list[ExecutionHandle]]]:
    models = (
        SessionRecord, SessionMessage, SessionTurnRecord, SessionInputRecord,
        SessionContextRecord, SessionSnapshot, TeamRecord, TeamMemberRecord,
        TeamActivationRecord, TeamMessageRecord, TeamRequestRecord, SandboxCommandRecord,
        ToolCallRecord, SubAgentRunRecord,
    )
    handles: list[ExecutionHandle] = []

    async def follow(handle: ExecutionHandle) -> AsyncIterator[dict[str, Any]]:
        handles.append(handle)
        yield {"type": "run_started", "turn_id": str(handle.turn_id)}

    monkeypatch.setattr(WorkspaceService, "require_active_membership", AsyncMock())
    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(ModelService, "select_provider", AsyncMock(return_value=None))
    monkeypatch.setattr(AgentDefinitionService, "require_runnable", AsyncMock())
    roster = AsyncMock(return_value=ROSTER)
    monkeypatch.setattr(TeamDefinitionService, "require_launch_roster", roster)
    monkeypatch.setattr(WorkflowService, "require_runnable", AsyncMock())
    monkeypatch.setattr(InteractionService, "end_turn_suspensions", AsyncMock())
    monkeypatch.setattr(TeamService, "interrupt_subagent_runs", AsyncMock())
    monkeypatch.setattr(ToolService, "unknown_calls", AsyncMock(return_value={}))
    monkeypatch.setattr(ApplicationRuntimeService, "validate_application_context", AsyncMock())
    monkeypatch.setattr(agent, "apply_user_prompt_hooks", AsyncMock(return_value="附加资料"))
    monkeypatch.setattr(execution, "dispatch_wakes", AsyncMock())
    monkeypatch.setattr(api, "follow_execution", follow)
    harness = builtin_harness()
    model = SimpleNamespace(model="test")
    service = AgentService(
        agent_runner=lambda: harness.agent_runtime(user_id=USER, workspace_id=WORKSPACE, llm=model),
        workflow_runner=lambda: harness.workflow_runtime(
            user_id=USER, workspace_id=WORKSPACE, llm=model
        ),
        cancel_turn=AsyncMock(),
    )
    app = FastAPI()
    app.include_router(api.router, prefix="/sessions")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=USER)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: WORKSPACE
    app.dependency_overrides[deps.get_agent_service] = lambda: service
    async with _connection() as connection:
        for cls in models:
            table = cls.__table__
            await connection.execute(CreateTable(table, include_foreign_key_constraints=[]))
            for index in table.indexes:
                if index.unique:
                    await connection.execute(CreateIndex(index))
        async with AsyncSession(
            bind=connection, autoflush=False, expire_on_commit=False,
            join_transaction_mode="create_savepoint",
        ) as db:
            async def get_db() -> AsyncIterator[AsyncSession]:
                # 请求之间不共享 ORM 身份映射。预建会话和后台操作也只读已提交的状态。
                db.expunge_all()
                async with AsyncSession(
                    bind=connection, autoflush=False, expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                ) as request_db:
                    yield request_db
                    await request_db.commit()

            app.dependency_overrides[deps.get_db] = get_db
            transport = ASGITransport(app=app)
            async with AsyncClient(transport=transport, base_url="http://test") as client:
                yield client, SessionService(db), handles


async def _finish(sessions: SessionService, session_id: UUID, turn_id: UUID) -> UUID | None:
    reply = [{"kind": "text", "text": "已处理"}]
    message = await sessions.add_message(session_id, "assistant", reply, turn_id=turn_id)
    wake = await sessions.complete_turn(session_id, turn_id, message.id)
    await sessions.db.commit()
    if not wake:
        return None
    return await sessions.repo.get_successor_turn_id(turn_id)


async def _start_and_check(
    sessions: SessionService,
    handle: ExecutionHandle,
    target: ExecutionTarget | None,
    *,
    temporary: bool = False,
) -> None:
    """分别核对调度器的启动参数和执行体拿到的回合身份，防止只改了会话展示。"""
    launch = await sessions.start_queued_turn(handle.turn_id)
    assert launch is not None and launch.session_id == handle.session_id
    view = (await sessions.turn_start(handle.session_id, handle.turn_id)).session
    actual = ExecutionTarget.from_ids(view.agent_id, view.workflow_id, view.team_definition_id)
    assert actual == target and view.temporary == temporary
    assert launch.workflow_id == view.workflow_id
    if target == TEAM:
        assert launch.delegated_team is not None
        assert launch.delegated_team.definition_id == TEAM.id
        assert launch.delegated_team.members == ROSTER.members
    else:
        assert launch.delegated_team is None
    await sessions.db.commit()


@pytest.mark.parametrize("target", [AGENT, TEAM, WORKFLOW], ids=["agent", "team", "workflow"])
@pytest.mark.parametrize("start", ["new", "empty", "development"])
def test_first_mention_only_routes_its_turn(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionTarget, start: str,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {
                "execution_target": target.to_dict(),
                "content": "独立分析",
                "client_input_id": "first-mention",
            }
            if start != "new":
                session = await sessions.create(user_id=USER, workspace_id=WORKSPACE)
                payload["session_id"] = str(session.id)
                if start == "development":
                    await sessions.bind_context(
                        session.id, USER, WORKSPACE, kind=APPLICATION_DEVELOPMENT_KIND,
                        target_kind=APPLICATION_TARGET_KIND, target_id=VERSION, state={},
                    )
                await sessions.db.commit()
            response = await client.post("/sessions/messages", json=payload)
            assert response.status_code == 200, response.text
            first = handles[-1]
            await _start_and_check(sessions, first, target, temporary=True)
            turn = await sessions.get_turn_required(first.turn_id)
            assert turn.execution_target["mentioned"] is True
            assert not await TeamService(sessions.db).list_roster(first.session_id)
            assert await _finish(sessions, first.session_id, first.turn_id) is None
            path = f"/sessions/{first.session_id}"
            stored = (await client.get(path)).json()["data"]
            assert stored["agent_id"] is None and stored["team_definition_id"] is None
            assert stored["workflow_id"] is None
            assert (await client.post("/sessions/messages", json=payload)).status_code == 200
            assert handles[-1].turn_id == first.turn_id and handles[-1].follow == "subscribe"
            execution.dispatch_wakes.assert_awaited_once()
            plain = {"session_id": str(first.session_id), "content": "谢谢"}
            assert (await client.post("/sessions/messages", json=plain)).status_code == 200
            await _start_and_check(sessions, handles[-1], None)
            history = (await client.get(f"{path}/turns")).json()["data"]
            assert [turn["execution_target"] for turn in history] == [target.to_dict(), None]

    asyncio.run(run())


@pytest.mark.parametrize(
    ("default", "chosen"), [(TEAM, WORKFLOW), (WORKFLOW, TEAM)], ids=["team", "workflow"]
)
def test_new_session_uses_explicit_default_only_after_first_delegation(
    monkeypatch: pytest.MonkeyPatch, default: ExecutionTarget, chosen: ExecutionTarget,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {
                "content": "先交给另一方",
                "default_execution_target": default.to_dict(),
                "execution_target": chosen.to_dict(),
                "client_input_id": "first",
            }
            response = await client.post("/sessions/messages", json=payload)
            assert response.status_code == 200, response.text
            first = handles[-1]
            await _start_and_check(sessions, first, chosen, temporary=True)
            TeamDefinitionService.require_launch_roster.assert_any_await(
                TEAM.id, WORKSPACE, snapshot=None
            )
            WorkflowService.require_runnable.assert_awaited_with(WORKFLOW.id, WORKSPACE)
            roster = await TeamService(sessions.db).list_roster(first.session_id)
            assert [member.agent_id for member in roster] == ([AGENT.id] if default == TEAM else [])
            assert await _finish(sessions, first.session_id, first.turn_id) is None
            assert (await client.post("/sessions/messages", json=payload)).status_code == 200
            assert handles[-1].session_id == first.session_id
            assert handles[-1].turn_id == first.turn_id
            changed = {**payload, "default_execution_target": AGENT.to_dict()}
            assert (await client.post("/sessions/messages", json=changed)).status_code == 409
            assert (await sessions.db.scalars(select(SessionRecord.id))).one() == first.session_id
            plain = {"session_id": str(first.session_id), "content": "现在使用默认对象"}
            assert (await client.post("/sessions/messages", json=plain)).status_code == 200
            await _start_and_check(sessions, handles[-1], default)

    asyncio.run(run())


@pytest.mark.parametrize(
    ("field", "target"),
    [("agent_id", AGENT), ("team_definition_id", TEAM), ("workflow_id", WORKFLOW)],
)
def test_legacy_id_creates_and_reuses_only_the_matching_default(
    monkeypatch: pytest.MonkeyPatch, field: str, target: ExecutionTarget,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {field: str(target.id), "content": "首次", "client_input_id": "original"}
            response = await client.post("/sessions/messages", json=payload)
            assert response.status_code == 200, response.text
            first = handles[-1]
            await _start_and_check(sessions, first, target)
            await _finish(sessions, first.session_id, first.turn_id)
            changed = {**payload, field: str(uuid4())}
            assert (await client.post("/sessions/messages", json=changed)).status_code == 409
            existing = {"session_id": str(first.session_id), "content": "旧客户端继续"}
            mismatch = {**existing, field: str(uuid4())}
            assert (await client.post("/sessions/messages", json=mismatch)).status_code == 409
            assert len(handles) == 1
            matching = {**existing, field: str(target.id)}
            assert (await client.post("/sessions/messages", json=matching)).status_code == 200
            await _start_and_check(sessions, handles[-1], target)
            inputs = select(SessionInputRecord.content).order_by(SessionInputRecord.sequence)
            assert list(await sessions.db.scalars(inputs)) == ["首次", "旧客户端继续"]

    asyncio.run(run())


def test_plain_inputs_merge_until_explicit_mention_of_the_same_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            initial = {"default_execution_target": AGENT.to_dict(), "content": "开始"}
            assert (await client.post("/sessions/messages", json=initial)).status_code == 200
            first = handles[-1]
            await _start_and_check(sessions, first, AGENT)
            base = {"session_id": str(first.session_id)}
            separate = {
                **base,
                "execution_target": AGENT.to_dict(),
                "content": "单独处理",
                "client_input_id": "standalone",
            }
            for payload in (
                {**base, "content": "补充一"},
                {**base, "content": "补充二"},
                separate,
                {**base, "content": "最后处理"},
            ):
                assert (await client.post("/sessions/messages", json=payload)).status_code == 200
                assert handles[-1].input_id is not None
            _, first_extra, second_extra, queued, _ = handles
            assert (await client.post("/sessions/messages", json=separate)).status_code == 200
            assert handles[-1].input_id == queued.input_id
            claimed = await sessions.claim_round_inputs(first.session_id, first.turn_id)
            assert claimed.input_ids == (first_extra.input_id, second_extra.input_id)
            merged = await sessions.db.get(SessionMessage, claimed.message_id)
            assert merged.content == "补充一\n\n补充二"
            successor = await _finish(sessions, first.session_id, first.turn_id)
            assert (await sessions.started_message(successor)).text == "单独处理"
            assert (await client.post("/sessions/messages", json=separate)).status_code == 200
            assert handles[-1].turn_id == successor and handles[-1].input_id is None
            await _start_and_check(sessions, handles[-1], AGENT)
            assert (await sessions.claim_round_inputs(first.session_id, successor)).user_inputs == 0
            last = await _finish(sessions, first.session_id, successor)
            assert (await sessions.started_message(last)).text == "最后处理"
            assert not await sessions.pending_inputs(first.session_id)

    asyncio.run(run())


def test_rejected_targets_preserve_default_team_and_existing_members(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {"content": "开发", "default_execution_target": TEAM.to_dict()}
            assert (await client.post("/sessions/messages", json=payload)).status_code == 200
            first = handles[-1]
            await _start_and_check(sessions, first, TEAM)
            await _finish(sessions, first.session_id, first.turn_id)
            teams = TeamService(sessions.db)
            original = await teams.list_roster(first.session_id)
            assert [member.agent_id for member in original] == [AGENT.id]
            path = f"/sessions/{first.session_id}"
            for target, check, status in (
                (WORKFLOW, AuthorizationService.require, 403),
                (WORKFLOW, WorkflowService.require_runnable, 404),
                (AGENT, AgentDefinitionService.require_runnable, 409),
            ):
                check.side_effect = AgentException.message("资源不可用", status_code=status)
                patch = {"default_execution_target": target.to_dict(), "title": "不应保存"}
                assert (await client.patch(path, json=patch)).status_code == status
                attempt = {
                    "session_id": str(first.session_id),
                    "execution_target": target.to_dict(),
                    "content": "不应入队",
                }
                assert (await client.post("/sessions/messages", json=attempt)).status_code == status
                check.side_effect = None
            empty = ExecutionTarget("team", uuid4())
            empty_roster = TeamLaunchRoster(empty.id, "空团队", ())
            TeamDefinitionService.require_launch_roster.return_value = empty_roster
            patch = {"default_execution_target": empty.to_dict()}
            assert (await client.patch(path, json=patch)).status_code == 409
            AuthorizationService.require.assert_awaited_with(
                WORKSPACE, USER, Permission.TEAM_DEFINITION_READ
            )
            data = (await client.get(path)).json()["data"]
            assert data["team_definition_id"] == str(TEAM.id) and data["title"] != "不应保存"
            current = await teams.list_roster(first.session_id)
            assert [member.id for member in current] == [member.id for member in original]
            assert (await sessions.db.scalars(select(SessionInputRecord.content))).one() == "开发"
            assert len(handles) == 1

    asyncio.run(run())


def test_implicit_retry_after_default_switch_follows_original_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            session = await sessions.create(user_id=USER, workspace_id=WORKSPACE, agent_id=AGENT.id)
            await sessions.db.commit()
            plain = {"session_id": str(session.id), "content": "继续", "client_input_id": "retry"}
            assert (await client.post("/sessions/messages", json=plain)).status_code == 200
            first = handles[-1]
            await _start_and_check(sessions, first, AGENT)
            await _finish(sessions, session.id, first.turn_id)
            patch = {"default_execution_target": WORKFLOW.to_dict()}
            assert (await client.patch(f"/sessions/{session.id}", json=patch)).status_code == 200
            assert (await client.post("/sessions/messages", json=plain)).status_code == 200
            assert handles[-1].turn_id == first.turn_id and handles[-1].follow == "subscribe"
            explicit = {**plain, "execution_target": WORKFLOW.to_dict()}
            assert (await client.post("/sessions/messages", json=explicit)).status_code == 409
            assert (await sessions.db.scalars(select(SessionTurnRecord.id))).one() == first.turn_id
            assert (await sessions.get_required(session.id)).workflow_id == WORKFLOW.id
            execution.dispatch_wakes.assert_awaited_once()
            agent.apply_user_prompt_hooks.assert_awaited_once()

    asyncio.run(run())


@pytest.mark.parametrize(("target", "permission"), TARGET_PERMISSIONS)
def test_permissions_rechecked_before_queued_delegation(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionTarget, permission: Permission,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            assert (await client.post("/sessions/messages", json={"content": "开始"})).is_success
            first = handles[-1]
            await _start_and_check(sessions, first, None)
            payload = {
                "session_id": str(first.session_id),
                "content": "临时协作",
                "execution_target": target.to_dict(),
            }
            assert (await client.post("/sessions/messages", json=payload)).is_success
            plain = {"session_id": str(first.session_id), "content": "后续普通发言"}
            assert (await client.post("/sessions/messages", json=plain)).is_success
            turn = await _finish(sessions, first.session_id, first.turn_id)
            assert turn is not None and await sessions.start_queued_turn(turn) is not None
            await sessions.db.commit()
            denied = AgentException.message("权限已撤销", status_code=403)
            # 会话权限仍然有效，仅撤销委派对象的使用权限。
            AuthorizationService.require.side_effect = [None, denied]
            with pytest.raises(AgentException, match="权限已撤销"):
                await sessions.turn_start(first.session_id, turn)
            AuthorizationService.require.assert_awaited_with(WORKSPACE, USER, permission)
            AuthorizationService.require.side_effect = None
            if target == TEAM:
                check = TeamDefinitionService.require_launch_roster
                check.side_effect = AgentException.message("团队已停用", status_code=409)
                with pytest.raises(AgentException, match="团队已停用"):
                    await sessions.turn_start(first.session_id, turn)
                check.assert_awaited_with(TEAM.id, WORKSPACE, snapshot=ROSTER.members)
            wake = await sessions.fail_turn(first.session_id, turn)
            successor = await sessions.repo.get_successor_turn_id(turn)
            assert wake and successor is not None
            assert (await sessions.get_turn_required(turn)).status == "failed"
            assert (await sessions.get_required(first.session_id)).team_definition_id is None
            assert await sessions.start_queued_turn(successor) is not None
            AuthorizationService.require.side_effect = denied
            with pytest.raises(AgentException, match="权限已撤销"):
                await sessions.turn_start(first.session_id, successor)
            AuthorizationService.require.assert_awaited_with(
                WORKSPACE, USER, Permission.SESSION_WRITE,
            )

    asyncio.run(run())


@pytest.mark.parametrize("target", [None, AGENT], ids=["system", "agent"])
def test_permissions_rechecked_before_merging_plain_inputs(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionTarget | None,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {
                "content": "首条",
                "default_execution_target": target.to_dict() if target else None,
            }
            assert (await client.post("/sessions/messages", json=payload)).is_success
            first = handles[-1]
            await _start_and_check(sessions, first, target)
            plain = {"session_id": str(first.session_id), "content": "补充发言"}
            assert (await client.post("/sessions/messages", json=plain)).is_success
            denied = AgentException.message("权限已撤销", status_code=403)
            AuthorizationService.require.side_effect = [None, denied] if target else [denied]
            with pytest.raises(AgentException, match="权限已撤销"):
                await sessions.claim_round_inputs(first.session_id, first.turn_id)
            pending = await sessions.pending_inputs(first.session_id)
            assert [item.content for item in pending] == ["补充发言"]
            history = await sessions.list_messages(first.session_id)
            assert [message.content for message in history] == ["首条"]

    asyncio.run(run())


def test_default_team_keeps_each_input_separate_and_rechecks_after_approval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {"content": "重构", "default_execution_target": TEAM.to_dict()}
            assert (await client.post("/sessions/messages", json=payload)).is_success
            first = handles[-1]
            session_id = first.session_id
            await _start_and_check(sessions, first, TEAM)
            for content in ("修复逻辑", "调整样式", "检查结果"):
                message = {"session_id": str(session_id), "content": content}
                if content == "检查结果":
                    message["execution_target"] = TEAM.to_dict()
                assert (await client.post("/sessions/messages", json=message)).is_success
                assert handles[-1].input_id is not None
            claimed = await sessions.claim_round_inputs(session_id, first.turn_id)
            assert claimed.user_inputs == 0
            records = select(SessionInputRecord).order_by(SessionInputRecord.sequence)
            for record in await sessions.db.scalars(records):
                assert record.execution_target["members"] == ROSTER.to_snapshot()["members"]
            turn_id = first.turn_id
            for content in ("修复逻辑", "调整样式", "检查结果"):
                turn_id = await _finish(sessions, session_id, turn_id)
                assert turn_id is not None
                launch = await sessions.start_queued_turn(turn_id)
                assert launch.delegated_team == ROSTER
                assert (await sessions.started_message(turn_id)).text == content
                start = await sessions.turn_start(session_id, turn_id)
                assert not start.session.temporary
                assert (await sessions.claim_round_inputs(session_id, turn_id)).user_inputs == 0
            await sessions.suspend_turn(session_id, turn_id)
            await sessions.db.commit()
            turn = await sessions.get_turn_required(turn_id)
            await sessions.queue_decided_turn(turn)
            resumed = await sessions.start_queued_turn(turn_id)
            assert resumed.interaction and resumed.delegated_team == ROSTER
            denied = AgentException.message("权限已撤销", status_code=403)
            AuthorizationService.require.side_effect = [None, denied]
            with pytest.raises(AgentException, match="权限已撤销"):
                await sessions.turn_start(session_id, turn_id)
            AuthorizationService.require.assert_awaited_with(
                WORKSPACE, USER, Permission.TEAM_DEFINITION_READ
            )
            assert not await sessions.pending_inputs(session_id)

    asyncio.run(run())


def test_legacy_team_turn_freezes_original_roster_and_auto_mail_does_not_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            first = {"content": "执行旧任务", "team_definition_id": str(TEAM.id)}
            assert (await client.post("/sessions/messages", json=first)).is_success
            session_id = handles[-1].session_id
            turn_id = handles[-1].turn_id
            turn = await sessions.get_turn_required(turn_id)
            # 0016 的存量默认 Team 轮次只有 ID。新定义调整过成员也不得影响旧轮次。
            turn.execution_target = TEAM.to_dict()
            await sessions.db.commit()
            lookup = TeamDefinitionService.require_launch_roster
            lookup.reset_mock()
            launch = await sessions.start_queued_turn(turn_id)
            assert launch.delegated_team == ROSTER
            assert turn.execution_target == {**TEAM.to_dict(), **ROSTER.to_snapshot()}
            lookup.assert_not_awaited()
            await sessions.turn_start(session_id, turn_id)
            lookup.assert_awaited_once_with(TEAM.id, WORKSPACE, snapshot=ROSTER.members)
            await _finish(sessions, session_id, turn_id)
            monkeypatch.setattr(settings, "team_max_auto_turns", 1)
            await TeamService(sessions.db).repo.add_message(
                session_id,
                sender=ROSTER.members[0].name,
                recipient="lead",
                content="旧队友回执",
                message_type="message",
            )
            wake, = await sessions.ensure_lead_turn(session_id)
            automatic = await sessions.start_queued_turn(wake.run_id)
            assert automatic.origin == "team" and automatic.delegated_team is None
            assert "旧队友回执" in (await sessions.started_message(wake.run_id)).text
            await sessions.db.commit()
            plain = {"session_id": str(session_id), "content": "新请求"}
            assert (await client.post("/sessions/messages", json=plain)).is_success
            assert (await sessions.claim_round_inputs(session_id, wake.run_id)).user_inputs == 0
            successor = await _finish(sessions, session_id, wake.run_id)
            assert (await sessions.start_queued_turn(successor)).delegated_team == ROSTER
            assert (await sessions.started_message(successor)).text == "新请求"

    asyncio.run(run())


def test_invalid_team_snapshot_fails_inside_execution_instead_of_using_current_roster(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {"content": "检查", "execution_target": TEAM.to_dict()}
            assert (await client.post("/sessions/messages", json=payload)).is_success
            handle = handles[-1]
            turn = await sessions.get_turn_required(handle.turn_id)
            turn.execution_target["members"] = []
            await sessions.db.commit()
            launch = await sessions.start_queued_turn(turn.id)
            assert launch is not None and turn.status == "running"
            with pytest.raises(AgentException, match="名单快照无效"):
                await sessions.turn_start(handle.session_id, turn.id)
            await sessions.fail_turn(handle.session_id, turn.id)
            assert turn.status == "failed"

    asyncio.run(run())


def test_resident_team_validates_frozen_members_and_current_definition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        original = TeamDefinitionService.require_launch_roster
        async with _client(monkeypatch) as (client, sessions, handles):
            first = {"content": "开发", "default_execution_target": TEAM.to_dict()}
            assert (await client.post("/sessions/messages", json=first)).is_success
            handle = handles[-1]
            await _start_and_check(sessions, handle, TEAM)
            await _finish(sessions, handle.session_id, handle.turn_id)
            # 定义换了人，当前会话只检验原名单，仍要求定义本身启用。
            replacement = SimpleNamespace(
                id=uuid4(), name="新成员", agent_id=uuid4(), role="测试", sort_order=0,
            )
            definition = SimpleNamespace(
                id=TEAM.id, name="新名称", is_enabled=True, members=[replacement],
            )
            monkeypatch.setattr(TeamDefinitionService, "require_launch_roster", original)
            get_definition = AsyncMock(return_value=definition)
            monkeypatch.setattr(TeamDefinitionService, "_get_required", get_definition)
            agent_check = AgentDefinitionService.require_runnable
            agent_check.reset_mock()
            plain = {"session_id": str(handle.session_id), "content": "按原分工继续"}
            assert (await client.post("/sessions/messages", json=plain)).is_success
            await _start_and_check(sessions, handles[-1], TEAM)
            assert agent_check.await_count > 0
            assert all(c.args == (AGENT.id, WORKSPACE) for c in agent_check.await_args_list)
            await _finish(sessions, handle.session_id, handles[-1].turn_id)
            agent_check.side_effect = AgentException.message("成员已停用", status_code=409)
            assert (await client.post("/sessions/messages", json=plain)).status_code == 409
            agent_check.side_effect = None
            definition.is_enabled = False
            assert (await client.post("/sessions/messages", json=plain)).status_code == 409
            assert len(handles) == 2

    asyncio.run(run())


@pytest.mark.parametrize("pinned", [False, True])
def test_workflow_provider_does_not_leak_into_agent_selection(
    monkeypatch: pytest.MonkeyPatch, pinned: bool,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            provider_id = uuid4()
            provider = SimpleNamespace(provider_id=provider_id, extra_config={})
            choose = ModelService.select_provider
            choose.return_value = provider
            first = {"content": "审批流程", "default_execution_target": WORKFLOW.to_dict()}
            if pinned:
                first["model_provider_id"] = str(provider_id)
            assert (await client.post("/sessions/messages", json=first)).is_success
            handle = handles[-1]
            await _start_and_check(sessions, handle, WORKFLOW)
            await _finish(sessions, handle.session_id, handle.turn_id)
            delegated = {
                "session_id": str(handle.session_id),
                "content": "临时分析",
                "execution_target": AGENT.to_dict(),
            }
            expected = provider_id if pinned else None
            choose.reset_mock()
            assert (await client.post("/sessions/messages", json=delegated)).is_success
            choose.assert_awaited_once_with(WORKSPACE, USER, expected, "agent")
            turn = handles[-1].turn_id
            await sessions.start_queued_turn(turn)
            view = (await sessions.turn_start(handle.session_id, turn)).session
            assert view.model_provider_id == expected and view.agent_id == AGENT.id
            assert (await sessions.get_required(handle.session_id)).model_provider_id == provider_id
            await _finish(sessions, handle.session_id, turn)
            path = f"/sessions/{handle.session_id}"
            switched = await client.patch(path, json={"default_execution_target": None})
            assert switched.is_success
            saved = switched.json()["data"]["model_provider_id"]
            assert saved == (str(expected) if expected else None)

    asyncio.run(run())


@pytest.mark.parametrize(
    "kind", [None, APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND, "ontology_exploration"]
)
def test_pinned_team_then_temporary_workflow_then_system_default(
    monkeypatch: pytest.MonkeyPatch, kind: str | None,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            first = {"execution_target": TEAM.to_dict(), "content": "开发页面"}
            pin = {"default_execution_target": TEAM.to_dict()}
            if kind:
                session = await sessions.create(user_id=USER, workspace_id=WORKSPACE)
                context = await sessions.bind_context(
                    session.id, USER, WORKSPACE, kind=kind,
                    target_kind=APPLICATION_TARGET_KIND if kind.startswith("application")
                    else "ontology_draft_version",
                    target_id=VERSION, state={"revision": 7},
                )
                first["session_id"] = str(session.id)
                await sessions.db.commit()
                assert (await client.patch(f"/sessions/{session.id}", json=pin)).is_success
            else:
                first.update(pin)
            response = await client.post("/sessions/messages", json=first)
            assert response.status_code == 200, response.text
            session_id = handles[0].session_id
            path = f"/sessions/{session_id}"
            assert (await client.get(path)).json()["data"]["team_definition_id"] == str(TEAM.id)
            assert len(await TeamService(sessions.db).list_roster(session_id)) == 1
            turn_id = handles[0].turn_id
            launch = await sessions.start_queued_turn(turn_id)
            assert launch.delegated_team == ROSTER and launch.workflow_id is None
            assert not (await sessions.turn_start(session_id, turn_id)).session.temporary
            if kind:
                assert launch.context_id == context.id
            if kind in {APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND}:
                inputs = await sessions.application_inputs(session_id, turn_id, USER, WORKSPACE)
                assert inputs[0].page is None
                expected_version = VERSION if kind == APPLICATION_RUNTIME_KIND else None
                assert inputs[0].production_version_id == expected_version
            await sessions.db.commit()
            reset = {"default_execution_target": None}
            assert (await client.patch(path, json=reset)).status_code == 409
            await _finish(sessions, session_id, turn_id)

            page = {
                "application_version_id": str(VERSION), "build_id": str(uuid4()),
                "page_instance_id": str(uuid4()), "route": "/orders", "state_version": 1,
                "selected": [], "filters": {},
            }
            second = {
                "session_id": str(session_id), "content": "核实需求",
                "execution_target": WORKFLOW.to_dict(), "client_input_id": "once",
            }
            if kind == APPLICATION_RUNTIME_KIND:
                second["application_context"] = page
            response = await client.post("/sessions/messages", json=second)
            assert response.status_code == 200, response.text
            turn_id = handles[-1].turn_id
            launch = await sessions.start_queued_turn(turn_id)
            assert launch.workflow_id == WORKFLOW.id
            assert (await sessions.turn_start(session_id, turn_id)).session.temporary
            if kind:
                assert launch.context_id == context.id
            if kind == APPLICATION_RUNTIME_KIND:
                ApplicationRuntimeService.validate_application_context.assert_awaited_once()
                inputs = await sessions.application_inputs(session_id, turn_id, USER, WORKSPACE)
                assert inputs[0].page.model_dump(mode="json") == page
            await sessions.db.commit()
            assert (await client.post("/sessions/messages", json=second)).status_code == 200
            assert handles[-1].turn_id == turn_id
            changed = {**second, "execution_target": AGENT.to_dict()}
            assert (await client.post("/sessions/messages", json=changed)).status_code == 409
            assert (await client.get(path)).json()["data"]["team_definition_id"] == str(TEAM.id)
            await _finish(sessions, session_id, turn_id)

            plain = {"session_id": str(session_id), "content": "根据反馈修改"}
            assert (await client.post("/sessions/messages", json=plain)).is_success
            await _start_and_check(sessions, handles[-1], TEAM)
            await _finish(sessions, session_id, handles[-1].turn_id)
            switched = await client.patch(path, json=reset)
            assert switched.status_code == 200, switched.text
            data = switched.json()["data"]
            assert data["id"] == str(session_id) and data["team_definition_id"] is None
            assert not await TeamService(sessions.db).list_roster(session_id)
            cleared = {"session_id": str(session_id), "content": "继续开发"}
            assert (await client.post("/sessions/messages", json=cleared)).status_code == 200
            launch = await sessions.start_queued_turn(handles[-1].turn_id)
            start = await sessions.turn_start(session_id, launch.turn_id)
            assert start.session.agent_id is None
            assert start.session.team_definition_id is None
            assert launch.workflow_id is None
            assert not start.session.temporary
            if kind:
                current = await sessions.require_active_context(session_id, USER, WORKSPACE)
                assert current.id == launch.context_id == context.id
                assert current.target_id == VERSION and current.state == {"revision": 7}
            history = (await client.get(f"{path}/turns")).json()["data"]
            targets = [turn["execution_target"] for turn in history]
            assert targets == [TEAM.to_dict(), WORKFLOW.to_dict(), TEAM.to_dict(), None]
            messages = await sessions.list_messages(session_id)
            texts = [m.content for m in messages if m.role == "user"]
            assert texts == ["开发页面", "核实需求", "根据反馈修改", "继续开发"]

    asyncio.run(run())


def test_team_collaboration_receipt_survives_reload_and_rejects_late_updates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {"default_execution_target": TEAM.to_dict(), "content": "制作销售首页"}
            assert (await client.post("/sessions/messages", json=payload)).is_success
            handle = handles[-1]
            await _start_and_check(sessions, handle, TEAM)
            path = f"/sessions/{handle.session_id}/turns"
            seat = ROSTER.members[0]
            member = Assignment(
                agent_id=seat.agent_id, name=seat.name, role=seat.role, task="实现销售列表",
                acceptance="能查看销售列表", paths=("src/App.tsx",), status="running", attempts=1,
            )
            working = Collaboration(
                team_name=ROSTER.name, phase="working", note="开发中", members=(member,),
                requires_changes=True, edit_sequence=5,
            )
            event = await sessions.save_collaboration(handle.turn_id, working)
            await sessions.db.commit()
            assert event.type == "collaboration_progress"
            current = (await client.get(path)).json()["data"]
            assert current[0]["collaboration"] == event.data == working.model_dump(mode="json")
            start = await sessions.turn_start(handle.session_id, handle.turn_id)
            assert start.turn.collaboration == working

            accepted = {
                "status": "succeeded", "report": "已交付销售列表",
                "decision": "accepted", "reason": "列表已集成并构建通过",
            }
            receipt = {
                "phase": "completed", "note": "负责人已验收", "build_status": "succeeded",
                "edit_sequence": 6, "build_id": uuid4(), "review_round": 1,
            }
            completed = working.with_member(member.model_copy(update=accepted))
            completed = completed.model_copy(update=receipt)
            event = await sessions.save_collaboration(handle.turn_id, completed)
            assert await _finish(sessions, handle.session_id, handle.turn_id) is None
            stored = select(func.jsonb_typeof(SessionTurnRecord.collaboration)).where(
                SessionTurnRecord.id == handle.turn_id
            )
            assert await sessions.db.scalar(stored) == "object"
            with pytest.raises(AgentException, match="协作已停止") as error:
                await sessions.save_collaboration(handle.turn_id, working)
            assert error.value.status_code == 409
            await sessions.db.rollback()
            history = (await client.get(path)).json()["data"]
            assert history[0]["turn_id"] == str(handle.turn_id)
            assert history[0]["status"] == "completed"
            assert history[0]["collaboration"] == event.data == completed.model_dump(mode="json")

    asyncio.run(run())


def test_cancelled_team_collaboration_marks_unfinished_members_interrupted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {"default_execution_target": TEAM.to_dict(), "content": "检查首页"}
            assert (await client.post("/sessions/messages", json=payload)).is_success
            handle = handles[-1]
            await _start_and_check(sessions, handle, TEAM)
            seat = ROSTER.members[0]
            member = Assignment(
                agent_id=seat.agent_id, name=seat.name, role=seat.role, status="running",
            )
            progress = Collaboration(
                team_name=ROSTER.name, phase="working", note="进行中", members=(member,),
            )
            await sessions.save_collaboration(handle.turn_id, progress)
            await sessions.db.commit()
            session, turn = await sessions.lock_turn_for_cancel(handle.session_id, handle.turn_id)
            await sessions.finish_turn_cancel(session, turn)
            await sessions.db.commit()
            response = await client.get(f"/sessions/{handle.session_id}/turns")
            item, = response.json()["data"]
            assert item["status"] == "interrupted"
            assert item["collaboration"]["phase"] == "blocked"
            assert item["collaboration"]["members"][0]["status"] == "interrupted"

    asyncio.run(run())


@pytest.mark.parametrize("archived", [False, True])
def test_previous_collaboration_uses_only_the_previous_task_in_the_frozen_context(
    monkeypatch: pytest.MonkeyPatch, archived: bool,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            session = await sessions.create(user_id=USER, workspace_id=WORKSPACE)
            session_id = session.id
            context = await sessions.bind_context(
                session_id, USER, WORKSPACE, kind=APPLICATION_DEVELOPMENT_KIND,
                target_kind=APPLICATION_TARGET_KIND, target_id=VERSION, state={},
            )
            await sessions.db.commit()
            payload = {
                "session_id": str(session_id), "execution_target": TEAM.to_dict(),
                "content": "制作销售首页",
            }
            pin = {"default_execution_target": TEAM.to_dict()}
            assert (await client.patch(f"/sessions/{session_id}", json=pin)).is_success
            assert (await client.post("/sessions/messages", json=payload)).is_success
            first = handles[-1]
            await _start_and_check(sessions, first, TEAM)
            member = Assignment(
                agent_id=AGENT.id, name="开发者", role="实现", status="succeeded",
                report="已实现首页", attempts=1, decision="accepted", reason="已集成",
            )
            result = Collaboration(
                team_name=ROSTER.name, phase="completed", note="已验收", members=(member,),
                build_status="succeeded", edit_sequence=5, review_round=2,
            )
            if archived:
                # 同一席位的追加任务未启动，也必须查得到它此前已交付的工作。
                interrupted = Assignment(
                    agent_id=AGENT.id, name=member.name, role=member.role,
                    status="interrupted", task="补充检查",
                )
                changes = {"phase": "blocked", "members": (interrupted,), "history": (member,)}
                result = result.model_copy(update=changes)
            await sessions.save_collaboration(first.turn_id, result)
            await _finish(sessions, session_id, first.turn_id)

            # 连续问进度和自动收件都不取代原任务。
            inquiry = {"session_id": str(session_id), "content": "进度如何？"}
            for _ in range(2):
                assert (await client.post("/sessions/messages", json=inquiry)).is_success
                turn_id = handles[-1].turn_id
                await sessions.start_queued_turn(turn_id)
                await sessions.record_lead_reply(turn_id, ROSTER.name)
                await _finish(sessions, session_id, turn_id)
            message = await sessions.add_message(session_id, "user", "自动收件")
            automatic = await sessions.repo.insert_queued_turn(session, message.id, "team")
            await sessions.repo.bind_message_to_turn(message, automatic.id)
            await sessions.start_queued_turn(automatic.id)
            await _finish(sessions, session_id, automatic.id)

            await sessions.bind_context(
                session_id, USER, WORKSPACE, kind=APPLICATION_DEVELOPMENT_KIND,
                target_kind=APPLICATION_TARGET_KIND, target_id=uuid4(), state={},
            )
            await sessions.db.commit()
            assert (await client.post("/sessions/messages", json=inquiry)).is_success
            other = handles[-1].turn_id
            await sessions.start_queued_turn(other)
            assert await sessions.previous_collaboration(session_id, other) is None
            await _finish(sessions, session_id, other)
            assert await sessions.activate_context(
                session_id, USER, WORKSPACE, context.id, validate_target=AsyncMock(),
            )
            await sessions.db.commit()
            assert (await client.post("/sessions/messages", json=inquiry)).is_success
            current = handles[-1].turn_id
            await sessions.start_queued_turn(current)

            all_turns = AsyncMock()
            history = AsyncMock()
            monkeypatch.setattr(sessions.repo, "list_session_turns", all_turns)
            monkeypatch.setattr(TeamService, "workflow_member_history", history)
            assert await sessions.previous_collaboration(session_id, current) == result
            assert await sessions.previous_collaboration(session_id, first.turn_id) is None
            assert await sessions.previous_collaboration(uuid4(), current) is None
            assert await sessions.previous_collaboration(session_id, uuid4()) is None
            all_turns.assert_not_awaited()
            history.assert_not_awaited()
            ToolService.unknown_calls.assert_not_awaited()

    asyncio.run(run())


@pytest.mark.parametrize("boundary", ["agent", "system", "empty-team", "not-started"])
def test_previous_collaboration_does_not_skip_an_unrelated_or_unstarted_task(
    monkeypatch: pytest.MonkeyPatch, boundary: str,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            first = {"default_execution_target": TEAM.to_dict(), "content": "核实需求"}
            assert (await client.post("/sessions/messages", json=first)).is_success
            handle = handles[-1]
            session_id = handle.session_id
            await _start_and_check(sessions, handle, TEAM)
            member = Assignment(
                agent_id=AGENT.id, name="开发者", role="实现", status="failed", attempts=1,
            )
            failed = Collaboration(
                team_name=ROSTER.name, phase="blocked", note="成员执行失败", members=(member,),
            )
            await sessions.save_collaboration(handle.turn_id, failed)
            await _finish(sessions, session_id, handle.turn_id)
            next_task = {"session_id": str(session_id), "content": "核实新任务"}
            if boundary == "agent":
                next_task["execution_target"] = AGENT.to_dict()
            if boundary == "system":
                reset = {"default_execution_target": None}
                assert (await client.patch(f"/sessions/{session_id}", json=reset)).is_success
            assert (await client.post("/sessions/messages", json=next_task)).is_success
            second = handles[-1].turn_id
            await sessions.start_queued_turn(second)
            assert await sessions.previous_collaboration(session_id, second) == failed
            if boundary == "not-started":
                idle = Assignment(agent_id=AGENT.id, name="开发者", role="实现")
                blocked = Collaboration(
                    team_name=ROSTER.name, phase="blocked", note="未取得源码", members=(idle,),
                )
                await sessions.save_collaboration(second, blocked)
            await _finish(sessions, session_id, second)
            inquiry = {
                "session_id": str(session_id), "content": "进度如何？",
                "execution_target": TEAM.to_dict(),
            }
            assert (await client.post("/sessions/messages", json=inquiry)).is_success
            current = handles[-1].turn_id
            assert await sessions.previous_collaboration(session_id, current) is None

    asyncio.run(run())


def test_team_without_snapshot_never_queries_member_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            history = AsyncMock(return_value={})
            monkeypatch.setattr(TeamService, "workflow_member_history", history)
            payload = {"default_execution_target": TEAM.to_dict(), "content": "查看需求"}
            assert (await client.post("/sessions/messages", json=payload)).is_success
            first = handles[-1]
            await _start_and_check(sessions, first, TEAM)
            await _finish(sessions, first.session_id, first.turn_id)
            response = await client.get(f"/sessions/{first.session_id}/turns")
            assert response.is_success, response.text
            (turn,) = response.json()["data"]
            assert turn["execution_target"] == TEAM.to_dict()
            assert turn["collaboration"] is None
            inquiry = {"session_id": str(first.session_id), "content": "进度如何？"}
            assert (await client.post("/sessions/messages", json=inquiry)).is_success
            assert await sessions.previous_collaboration(first.session_id, handles[-1].turn_id) is None
            history.assert_not_awaited()

    asyncio.run(run())


def test_workflow_history_requires_actual_member_runs_and_excludes_agent_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {"default_execution_target": WORKFLOW.to_dict(), "content": "查看需求"}
            assert (await client.post("/sessions/messages", json=payload)).is_success
            first = handles[-1]
            await _start_and_check(sessions, first, WORKFLOW)
            await _finish(sessions, first.session_id, first.turn_id)
            second = {"session_id": str(first.session_id), "content": "核实需求"}
            assert (await client.post("/sessions/messages", json=second)).is_success
            handle = handles[-1]
            await _start_and_check(sessions, handle, WORKFLOW)
            teams = TeamService(sessions.db)
            parent = member_call(handle.turn_id, AGENT.id)

            # 同一任务重试只展示最后一次结果。主 Agent 单独委派的调用不能算作编排成员。
            for report in (None, "已核实需求\n```ts\n源码片段\n```"):
                run_id = await teams.open_subagent_run(
                    handle.session_id, "review", "内部材料", agent_id=AGENT.id,
                    agent_name="评审", parent=parent,
                )
                error = "首次失败详情" if report is None else None
                assert await teams.finish_subagent_run(run_id, report=report, error=error)
            unrelated = await teams.open_subagent_run(
                handle.session_id, "delegate", "额外委派", agent_id=uuid4(), agent_name="其他 Agent",
                parent=ToolCaller.lead(handle.turn_id).key("ordinary-agent"),
            )
            assert await teams.finish_subagent_run(unrelated, report="无关报告")
            await _finish(sessions, handle.session_id, handle.turn_id)

            response = await client.get(f"/sessions/{handle.session_id}/turns")
            assert response.is_success, response.text
            nothing, actual = response.json()["data"]
            assert nothing["execution_target"] == actual["execution_target"] == WORKFLOW.to_dict()
            assert nothing["collaboration"] is None
            history = actual["collaboration"]
            assert history["phase"] == "completed"
            assignment, = history["members"]
            assert assignment["assignment_id"] == parent.tool_use_id
            assert assignment["agent_id"] == str(AGENT.id)
            assert assignment["name"] == "评审" and assignment["role"] == "工作流成员"
            assert assignment["status"] == "succeeded" and assignment["attempts"] == 2
            assert assignment["report"] == "已核实需求"
            for hidden in ("源码片段", "内部材料", "首次失败详情", "其他 Agent", "无关报告"):
                assert hidden not in response.text

            inquiry = {
                "session_id": str(handle.session_id), "content": "进度如何？",
                "execution_target": TEAM.to_dict(),
            }
            assert (await client.post("/sessions/messages", json=inquiry)).is_success
            restore = AsyncMock(wraps=TeamService(sessions.db).workflow_member_history)
            monkeypatch.setattr(TeamService, "workflow_member_history", restore)
            ToolService.unknown_calls.reset_mock()
            previous = await sessions.previous_collaboration(handle.session_id, handles[-1].turn_id)
            assert previous == Collaboration.model_validate(history)
            restore.assert_awaited_once_with(handle.session_id, [handle.turn_id])
            ToolService.unknown_calls.assert_not_awaited()

    asyncio.run(run())


def test_queue_temporary_team_approval_and_plain_successor(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            request = {"default_execution_target": AGENT.to_dict(), "content": "开始"}
            assert (await client.post("/sessions/messages", json=request)).status_code == 200
            first = handles[-1]
            session_id = first.session_id
            await sessions.start_queued_turn(first.turn_id)
            await sessions.db.commit()
            for chosen, body in [(TEAM, "独立分析"), (WORKFLOW, "核对"), (None, "后续")]:
                payload = {"content": body, "session_id": str(session_id)}
                if chosen:
                    payload["execution_target"] = chosen.to_dict()
                assert (await client.post("/sessions/messages", json=payload)).status_code == 200
                assert handles[-1].input_id is not None
            assert (await sessions.claim_round_inputs(session_id, first.turn_id)).user_inputs == 0
            team_turn = await _finish(sessions, session_id, first.turn_id)
            launch = await sessions.start_queued_turn(team_turn)
            assert launch.delegated_team == ROSTER
            assert (await sessions.started_message(team_turn)).text == "独立分析"
            assert not await TeamService(sessions.db).list_roster(session_id)
            assert (await sessions.claim_round_inputs(session_id, team_turn)).user_inputs == 0
            await sessions.attach_execution_report(team_turn, "仅本轮可见的成员分析")
            await sessions.suspend_turn(session_id, team_turn)
            await sessions.db.commit()
            path = f"/sessions/{session_id}"
            response = await client.patch(path, json={"default_execution_target": None})
            assert response.status_code == 409
            turn = await sessions.get_turn_required(team_turn)
            await sessions.queue_decided_turn(turn)
            resumed = await sessions.start_queued_turn(team_turn)
            assert resumed.interaction and resumed.delegated_team == ROSTER
            resumed_start = await sessions.turn_start(session_id, team_turn)
            assert resumed_start.session.team_definition_id == TEAM.id
            model_input = await sessions.turn_context(team_turn, None)
            assert model_input.current[0]["content"] == "独立分析\n\n附加资料\n\n仅本轮可见的成员分析"
            workflow_turn = await _finish(sessions, session_id, team_turn)
            assert (await sessions.start_queued_turn(workflow_turn)).workflow_id == WORKFLOW.id
            assert (await sessions.started_message(workflow_turn)).text == "核对"
            assert (await sessions.claim_round_inputs(session_id, workflow_turn)).user_inputs == 0
            successor = await _finish(sessions, session_id, workflow_turn)
            assert (await sessions.started_message(successor)).text == "后续"
            assert (await sessions.turn_start(session_id, successor)).session.agent_id == AGENT.id
            assert "仅本轮可见" not in str((await sessions.turn_context(successor, None)).history)
            assert not await sessions.pending_inputs(session_id)

    asyncio.run(run())


def test_explicit_default_idempotency_and_denied_targets(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _client(monkeypatch) as (client, sessions, handles):
            payload = {
                "content": "保持原文", "default_execution_target": None,
                "execution_target": AGENT.to_dict(), "client_input_id": "chosen",
            }
            assert (await client.post("/sessions/messages", json=payload)).status_code == 200
            first = handles[-1]
            path = f"/sessions/{first.session_id}"
            assert (await client.get(path)).json()["data"]["agent_id"] is None
            actual = await sessions.turn_start(first.session_id, first.turn_id)
            assert actual.session.agent_id == AGENT.id and actual.session.temporary
            assert (await client.post("/sessions/messages", json=payload)).status_code == 200
            assert handles[-1].turn_id == first.turn_id
            payload.pop("default_execution_target")
            assert (await client.post("/sessions/messages", json=payload)).status_code == 409
            denied = {**payload, "session_id": str(first.session_id), "client_input_id": "other"}
            denied_error = AgentException.message("无权限", status_code=403)
            AuthorizationService.require.side_effect = denied_error
            assert (await client.post("/sessions/messages", json=denied)).status_code == 403
            AuthorizationService.require.assert_awaited_with(WORKSPACE, USER, Permission.AGENT_READ)
            AuthorizationService.require.side_effect = None
            for status in (404, 409):
                error = AgentException.message("不可用", status_code=status)
                AgentDefinitionService.require_runnable.side_effect = error
                assert (await client.post("/sessions/messages", json=denied)).status_code == status
                AgentDefinitionService.require_runnable.assert_awaited_with(AGENT.id, WORKSPACE)
            records = list(await sessions.db.scalars(select(SessionInputRecord)))
            assert len(records) == 1 and records[0].content == "保持原文"

    asyncio.run(run())


def test_contract_rejects_names_and_ambiguous_targets() -> None:
    assert required_permission("session.api", "get_session") == Permission.SESSION_READ
    for extra in (
        {"execution_target": {"type": "team", "name": "开发团队"}},
        {"execution_target": {"type": "agent", "id": "名称"}},
        {"execution_target": {"type": "unknown", "id": str(uuid4())}},
        {"execution_target": AGENT.to_dict(), "workflow_id": str(WORKFLOW.id)},
        {"default_execution_target": None, "session_id": str(uuid4())},
    ):
        with pytest.raises(ValidationError):
            SessionSendMessageRequest(content="发言", **extra)


def test_execution_migration_preserves_historic_identities(monkeypatch: pytest.MonkeyPatch) -> None:
    def verify(connection: Connection) -> None:
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0016_execution_targets")
        assert revision.down_revision == "0015_turn_context_usage"
        migration = revision.module
        monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        create = text(
            "CREATE TEMP TABLE sessions "
            "(id int, agent_id uuid, team_definition_id uuid, workflow_id uuid)"
        )
        connection.execute(create)
        insert = text(
            "INSERT INTO pg_temp.sessions VALUES (1, :agent, null, null), (2, null, :team, null), "
            "(3, null, null, :workflow), (4, null, null, null)"
        )
        connection.execute(insert, {"agent": AGENT.id, "team": TEAM.id, "workflow": WORKFLOW.id})
        tables = ("session_inputs", "session_turns")
        for table in tables:
            sql = f"CREATE TEMP TABLE {table} AS SELECT id AS session_id FROM pg_temp.sessions"
            connection.execute(text(sql))
        migration.upgrade()
        comment = text(
            "SELECT col_description(attrelid, attnum) FROM pg_attribute "
            "WHERE attrelid = 'pg_temp.sessions'::regclass AND attname = :name"
        )
        for name in ("agent_id", "team_definition_id", "workflow_id"):
            expected = SessionRecord.__table__.c[name].comment
            assert connection.scalar(comment, {"name": name}) == expected
        connection.execute(text("UPDATE pg_temp.sessions SET agent_id = NULL"))
        for table in tables:
            sql = f"SELECT execution_target FROM pg_temp.{table} ORDER BY session_id"
            rows = connection.scalars(text(sql))
            assert list(rows) == [AGENT.to_dict(), TEAM.to_dict(), WORKFLOW.to_dict(), None]
        migration.downgrade()
        assert "锁定" in connection.scalar(comment, {"name": "workflow_id"})
        for table in tables:
            rows = connection.execute(text(f"SELECT * FROM pg_temp.{table}"))
            assert list(rows.keys()) == ["session_id"] and len(rows.all()) == 4

    async def run() -> None:
        async with _connection() as connection:
            await connection.run_sync(verify)

    asyncio.run(run())
