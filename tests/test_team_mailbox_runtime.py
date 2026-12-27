"""用专用 PostgreSQL 验证负责人自主派工、并发推进、协作追问、验收和邮箱轨迹。"""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.schema import CreateTable

from agent.service import AgentDefinitionService, AgentRuntimeConfig
from application.actions import _archive
from application.models import (
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionOntologyBindingRecord,
    ApplicationVersionRecord,
    ApplicationWorkspaceRecord,
)
from application.service import ApplicationService
from authorization.service import AuthorizationService
from core.events import BlockType
from core.run_events import LocalRunEventStore
from core.storage_names import team_stream_key
from harness.adapters.tools.builtin import application_development
from harness.app.ports import ModelEventKind, ModelSettings, ModelStreamEvent, ModelTurnResult
from harness.bootstrap import builtin_harness
from harness.domain.collaboration import (
    Collaboration,
    MemberDecision,
    PlannedTask,
    TeamAcceptance,
    TeamPlan,
)
from harness.domain.context import Context
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult, UserMessage
from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord
from model_service.service import ModelService
from permission.actions import PermissionReads
from plan.models import SessionPlanRecord
from runtime import (
    agent,
    artifact_context,
    execution,
    lead,
    lead_loop,
    team_collaboration,
    turn_follow,
)
from runtime.operations.admission import Admitted, MessageTarget, admit_message
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionSnapshot,
    SessionTurnRecord,
)
from session.schemas import SessionSendMessageRequest
from session.service import SessionService, SessionView, TurnLaunch
from team.models import (
    SubAgentRunRecord,
    TeamActivationRecord,
    TeamMemberMessageRecord,
    TeamMemberRecord,
    TeamMessageRecord,
)
from team.service import TeamService
from team_definition.service import TeamDefinitionService, TeamLaunchRoster, TeamRosterMember
from tests import test_mailbox_execution
from tests.test_team_roster_switch import _database
from tools import actions
from tools.models import ToolCallRecord
from tools.repository import ToolCatalogRepository
from workspace.service import WorkspaceService

single_slot_store = test_mailbox_execution.store
_MEMBERS = (TeamRosterMember("产品", "需求", uuid4()), TeamRosterMember("复核", "审查", uuid4()))
_ROSTER = TeamLaunchRoster(uuid4(), "销售组", _MEMBERS)
_TABLES = (
    SessionRecord, SessionMessage, SessionInputRecord, SessionTurnRecord, SessionContextRecord,
    SessionSnapshot, SessionPlanRecord, RuntimeSuspensionRecord, InteractionRequestRecord,
    SubAgentRunRecord, ToolCallRecord,
)
_QUESTION = "核对销售首页的日期筛选需求"
_REPORT = "用户需要按下单日期筛选。"
_FOLLOW_UP = "请补充日期范围的边界规则。"
_DETAIL = "筛选区间包含开始日和结束日。"
_LEAD_QUESTION = "请补充默认展示条件。"
_LEAD_DETAIL = "默认展示全部日期。"
_REVIEW = '{"verdict":"passed","evidence":"已核实筛选条件。"}'
_ANSWER = "销售首页按下单日期筛选，包含起止日期。"
_GREETING = "你好"
_REPLY = "你好！有什么可以帮你？"
_WORK = PlannedTask(
    seat=1, stage="work", task="分析日期筛选", acceptance="指出筛选字段", paths=[],
)
_CHECK = PlannedTask(
    seat=2, stage="review", task="复核日期范围", acceptance="核实边界", paths=[],
)
_PLAN = TeamPlan(requires_changes=False, tasks=[_WORK, _CHECK])
_DELEGATE = ToolCall("delegate", "TeamDelegate", _PLAN.model_dump(mode="json"))
_FIRST_PLAN = TeamPlan(requires_changes=False, tasks=[_WORK])
_FIRST = ToolCall("first", "TeamDelegate", _FIRST_PLAN.model_dump(mode="json"))
_ADDITIONAL = PlannedTask(
    seat=2, stage="work", task="确定边界规则", acceptance="指出起止日期是否计入", paths=[],
)
_ASK = ToolCall("check-default", "SendMessage", {"recipient": "产品", "content": _LEAD_QUESTION})
_REVIEW_STEPS = (
    _DELEGATE,
    ToolCall("wait-work", "TeamWait"),
    ToolCall("wait-review", "TeamWait"),
    ToolCall("wait-follow-up", "TeamWait"),
    _ASK,
    ToolCall("wait-default", "TeamWait"),
    _ANSWER,
)


class _Model:
    """负责人先自行答复或调用工具。复核时通过真实 SendMessage 唤醒已交付的产品席位。"""

    provider = "openai"
    model = "test"

    def __init__(
        self,
        steps: tuple[ToolCall | tuple[ToolCall, ...] | str, ...] = _REVIEW_STEPS,
        *,
        seats: tuple[int, ...] = (1, 2),
    ) -> None:
        self.requests: list[Context[None]] = []
        self.lead_requests: list[Context[None]] = []
        self.steps = steps
        self.seats = seats
        self.acceptance = ""
        self.report = _REPORT
        self.product_started = asyncio.Event()
        self.release_product = asyncio.Event()
        self.release_product.set()
        self.second_started = asyncio.Event()

    async def complete_structured(
        self, context: Context, settings: ModelSettings,
    ) -> TeamAcceptance:
        assert context.output_type is TeamAcceptance
        assert not self.acceptance
        self.acceptance = context.messages[-1].text
        decisions = [
            MemberDecision(seat=seat, decision="accepted", reason=f"采纳第 {seat} 项交付")
            for seat in self.seats
        ]
        return TeamAcceptance(decisions=decisions, answer_supported=True)

    async def stream(
        self, context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        self.requests.append(context)
        first = context.messages[0]
        assert isinstance(first, UserMessage)
        if "'产品'" in first.text:
            self.product_started.set()
            await self.release_product.wait()
            latest = context.messages[-1].text
            report = self.report
            if _FOLLOW_UP in latest or _ADDITIONAL.task in latest:
                report = _DETAIL
            if _LEAD_QUESTION in latest:
                report = _LEAD_DETAIL
            result = ModelTurnResult(text=report, stop_reason="stop")
        elif "'复核'" in first.text:
            latest = context.messages[-1]
            if isinstance(latest, UserMessage) and _ADDITIONAL.task in latest.text:
                self.second_started.set()
                result = ModelTurnResult(text=_DETAIL, stop_reason="stop")
            elif isinstance(latest, UserMessage):
                args = {"recipient": "产品", "content": _FOLLOW_UP}
                ask = ToolCall("check-dates", "SendMessage", args)
                result = ModelTurnResult(tool_calls=[ask], stop_reason="tool_use")
            else:
                result = ModelTurnResult(text=_REVIEW, stop_reason="stop")
        else:
            result = await self._lead(context)
            if result.text:
                yield ModelStreamEvent(
                    ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT,
                )
                yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text=result.text)
                yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def _lead(self, context: Context[None]) -> ModelTurnResult:
        step = self.steps[len(self.lead_requests)]
        self.lead_requests.append(context)
        names = {tool.name for tool in context.tools}
        assert {"TeamDelegate", "TeamWait", "TeamList", "SendMessage", "ListMessages"} <= names
        assert names.isdisjoint({"TeamCreate", "TeamSpawn", "Agent"})
        if isinstance(step, str):
            return ModelTurnResult(text=step, stop_reason="stop")
        if isinstance(step, tuple):
            # 双槽场景先等产品席位进入模型，再让负责人处理自己的工具和追加分工。
            await self.product_started.wait()
            return ModelTurnResult(tool_calls=list(step), stop_reason="tool_use")
        return ModelTurnResult(tool_calls=[step], stop_reason="tool_use")


async def _admit(
    db: AsyncSession, roster: TeamLaunchRoster, temporary: bool, question: str, development: bool,
) -> TurnLaunch:
    session = SessionRecord(id=uuid4(), user_id=uuid4(), workspace_id=uuid4())
    original = roster
    if temporary:
        namesake = TeamRosterMember("产品", "原团队产品", uuid4())
        original = TeamLaunchRoster(uuid4(), "常驻组", (namesake,))
    session.team_definition_id = original.definition_id
    db.add(session)
    if development:
        context = SessionContextRecord(
            session_id=session.id, kind=APPLICATION_DEVELOPMENT_KIND,
            target_kind=APPLICATION_TARGET_KIND, target_id=uuid4(),
            state={"expected_edit_sequence": 2}, created_by=session.user_id,
        )
        db.add(context)
    await db.flush()
    await TeamService(db).replace_roster(session.id, original, str(session.user_id))
    payload = SessionSendMessageRequest(
        session_id=session.id,
        content=question,
        execution_target={"type": "team", "id": roster.definition_id} if temporary else None,
    )
    sessions = SessionService(db)
    routing = await sessions.resolve_message_routing(payload, session.user_id, session.workspace_id)
    assert routing.temporary is temporary and routing.target.id == roster.definition_id
    target = MessageTarget(
        session_id=session.id, user_id=session.user_id, workspace_id=session.workspace_id,
        routing=routing, client_input_id=str(uuid4()),
    )
    admitted = await admit_message(db, target, payload.content, None)
    assert isinstance(admitted, Admitted)
    launch = await sessions.start_queued_turn(admitted.turn_id)
    assert launch is not None and launch.delegated_team == roster
    return launch


async def _prepare_draft(
    sessions: async_sessionmaker[AsyncSession], launch: TurnLaunch,
) -> None:
    """应用表和运行表共用本测试的独占 schema，不读取已有应用。"""
    engine = sessions.kw["bind"]
    mapping = engine.get_execution_options()["schema_translate_map"]
    translated = {**mapping, "application": mapping["runtime"]}
    engine.update_execution_options(schema_translate_map=translated)
    models = (
        ApplicationRecord, ApplicationTemplateReleaseRecord, ApplicationVersionRecord,
        ApplicationVersionOntologyBindingRecord, ApplicationBuildRecord, ApplicationRuntimeRecord,
        ApplicationWorkspaceRecord,
    )
    async with sessions.begin() as db:
        for model in models:
            await db.execute(CreateTable(model.__table__, include_foreign_key_constraints=[]))
        context = await db.get(SessionContextRecord, launch.context_id)
        app = ApplicationRecord(
            id=uuid4(), workspace_id=launch.workspace_id, developer_user_id=launch.user_id,
            name="销售首页",
        )
        template = ApplicationTemplateReleaseRecord(
            id=uuid4(), template_name="页面", version_number="1.0.0", sandbox_template_id="test",
            image_digest="test", source_artifact_id=uuid4(), runtime_sdk_version="1",
            protected_files=["index.html"], published_at=datetime.now(UTC),
        )
        draft = ApplicationVersionRecord(
            id=context.target_id, application_id=app.id, template_release_id=template.id,
            source_artifact_id=uuid4(), edit_sequence=context.state["expected_edit_sequence"],
        )
        db.add_all([app, template, draft])


@asynccontextmanager
async def _running_team(
    monkeypatch: pytest.MonkeyPatch, model: _Model, *, temporary: bool = False,
    question: str = _QUESTION, development: bool = False, with_draft: bool = False,
) -> AsyncIterator[tuple[async_sessionmaker[AsyncSession], TurnLaunch, asyncio.Task[None]]]:
    """只替换外部配置、权限和模型。入队、执行、通信、工具账本和验收走真实实现。"""
    async def config(workspace_id: UUID, agent_id: UUID) -> AgentRuntimeConfig:
        member = next(item for item in _MEMBERS if item.agent_id == agent_id)
        return AgentRuntimeConfig(
            agent_id=agent_id, name=member.name, system_prompt=member.role, model_name=None,
            tool_runtime_names=(), skill_ids=(), skill_names=(), description=None,
        )

    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(ModelService, "select_provider", AsyncMock(return_value=None))
    lookup = AsyncMock(return_value=_ROSTER)
    monkeypatch.setattr(TeamDefinitionService, "require_launch_roster", lookup)
    monkeypatch.setattr(AgentDefinitionService, "get_runtime_config", AsyncMock(side_effect=config))
    monkeypatch.setattr(AgentDefinitionService, "list_delegate_catalog", AsyncMock(return_value=()))
    monkeypatch.setattr(PermissionReads, "evaluate", AsyncMock(return_value="allow"))
    monkeypatch.setattr(ToolCatalogRepository, "get_by_runtime_name", AsyncMock(return_value=None))
    hooks = SimpleNamespace(trigger=AsyncMock(return_value=[]))
    monkeypatch.setattr(actions, "get_hook_registry", Mock(return_value=hooks))
    monkeypatch.setattr(lead, "apply_stop_hooks", AsyncMock(return_value=None))
    monkeypatch.setattr(lead_loop, "read_skill_catalog", AsyncMock(return_value=""))
    dispatch = AsyncMock()
    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)
    memory = SimpleNamespace(
        inherited=AsyncMock(return_value=None), recall=AsyncMock(return_value=None),
        on_turn_completed=AsyncMock(return_value=None),
    )
    runtime = replace(builtin_harness(), scoped_tools=()).team_runtime(llm=model, memory=memory)
    async with _database(*_TABLES) as sessions:
        for module in (execution, agent, lead, lead_loop, artifact_context, turn_follow):
            monkeypatch.setattr(module, "AsyncSessionLocal", sessions)
        async with sessions.begin() as db:
            launch = await _admit(db, _ROSTER, temporary, question, development or with_draft)
        if with_draft:
            monkeypatch.setattr(application_development, "AsyncSessionLocal", sessions)
            await _prepare_draft(sessions, launch)
        await runtime.launch_turn(launch)
        task = execution.local_execution_task(launch.turn_id)
        assert task is not None
        try:
            yield sessions, launch, task
        finally:
            if not task.done():
                task.cancel()
                await asyncio.wait_for(task, timeout=10)
        assert not execution._execution_slots.locked() and not execution._slot_holders
        dispatch.assert_not_awaited()


@pytest.mark.parametrize("temporary", [False, True], ids=["default", "mentioned"])
@pytest.mark.parametrize("development", [False, True], ids=["chat", "development"])
def test_greeting_stays_with_leader_without_mailbox_or_draft_changes(
    monkeypatch: pytest.MonkeyPatch,
    single_slot_store: LocalRunEventStore,
    temporary: bool,
    development: bool,
) -> None:
    """负责人直接回答时，问候只经过一次主模型，不读取草稿或触发协作。"""
    materials = AsyncMock()
    source = AsyncMock()
    open_workspace = MagicMock()
    save = AsyncMock()
    monkeypatch.setattr(team_collaboration, "load_collaboration_context", materials)
    monkeypatch.setattr(application_development, "open_workspace", open_workspace)
    monkeypatch.setattr(ApplicationService, "get_development_source", source)
    monkeypatch.setattr(ApplicationService, "save_development_source", save)

    async def run() -> None:
        model = _Model((_REPLY,))
        running = _running_team(
            monkeypatch, model, temporary=temporary, question=_GREETING, development=development,
        )
        async with running as (sessions, launch, task):
            await asyncio.wait_for(task, timeout=15)
            async with sessions() as db:
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.status == "completed"
                state = Collaboration.model_validate(turn.collaboration)
                assert state.phase == "lead_only" and not state.members and not state.mailbox
                summary, = await SessionService(db).turn_summaries(launch.session_id)
                assert summary.collaboration is None
                assert summary.execution_target.id == _ROSTER.definition_id
                for table in (
                    TeamMessageRecord, TeamActivationRecord, TeamMemberMessageRecord,
                    SubAgentRunRecord, RuntimeSuspensionRecord, InteractionRequestRecord,
                ):
                    assert await db.scalar(select(table.id)) is None
                members = list(await db.scalars(select(TeamMemberRecord)))
                assert all(member.scope_turn_id is None for member in members)
                if temporary:
                    resident, = members
                    assert resident.name == "产品" and resident.agent_id != _MEMBERS[0].agent_id
                else:
                    assert {item.agent_id for item in members} == {m.agent_id for m in _MEMBERS}
                if development:
                    context, = await db.scalars(select(SessionContextRecord))
                    assert context.id == turn.context_id
                    assert context.state == {"expected_edit_sequence": 2} and context.revision == 0
                rows = await db.scalars(select(SessionMessage).order_by(SessionMessage.sequence))
                question, answer = rows
                assert question.content == _GREETING and _REPLY in str(answer.content)
                assert await db.scalar(select(ToolCallRecord.id)) is None
                assert not model.acceptance and model.requests == model.lead_requests
                assert len(model.requests) == 1
                assert model.requests[0].messages[0].text == _GREETING
            materials.assert_not_awaited()
            open_workspace.assert_not_called()
            source.assert_not_awaited()
            save.assert_not_awaited()
            notices = await single_slot_store.capture(team_stream_key(launch.session_id))
            assert not notices.entries
            progress = await single_slot_store.capture(str(launch.turn_id))
            events = [item for _, item in progress.entries]
            assert events[-1]["type"] == "run_end" and events[-1]["status"] == "completed"
            assert not any(item["type"] == "collaboration_progress" for item in events)
            stream = turn_follow.subscribe_turn(launch.turn_id)
            snapshot, terminal = [item async for item in stream]
            assert not snapshot["state"].get("collaboration") and terminal == events[-1]

    asyncio.run(run())


@pytest.mark.parametrize("temporary", [False, True], ids=["default", "mentioned"])
def test_team_turn_uses_only_mailbox_for_work_review_and_follow_up(
    monkeypatch: pytest.MonkeyPatch, single_slot_store: LocalRunEventStore, temporary: bool,
) -> None:
    async def run() -> None:
        model = _Model()
        running = _running_team(monkeypatch, model, temporary=temporary)
        async with running as (sessions, launch, task):
            await asyncio.wait_for(task, timeout=15)
            async with sessions() as db:
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.status == "completed"
                assert not await db.scalar(select(SubAgentRunRecord.id))
                state = Collaboration.model_validate(turn.collaboration)
                assert state.phase == "completed" and state.review_round == 1
                assert [item.decision for item in state.members] == ["accepted", "accepted"]
                assert all(item.attempts == 1 for item in state.members)
                assignment_ids = {UUID(item.assignment_id) for item in state.members}
                activations = list(await db.scalars(select(TeamActivationRecord)))
                assert len(activations) == 4
                assert {item.assignment_id for item in activations} == assignment_ids
                assert all(item.turn_id == turn.id for item in activations)
                assert all(item.status == "completed" and item.read_only for item in activations)
                runs = {item.id: item for item in activations}
                messages = list(await db.scalars(select(TeamMessageRecord)))
                assert all(mail.turn_id == turn.id and mail.read_at for mail in messages)
                read = {entry.id for entry in state.mailbox if entry.read}
                assert read == {mail.id for mail in messages}
                assert sum(mail.message_type == "assignment" for mail in messages) == 2
                questions = [mail for mail in messages if mail.message_type == "message"]
                assert len(questions) == 2
                assert {mail.sender for mail in questions} == {"复核", "lead"}
                assert all(mail.recipient == "产品" for mail in questions)
                assert all(runs[mail.activation_id].read_only for mail in questions)
                replies = [mail for mail in messages if mail.recipient == "lead"]
                expected = {_REPORT, _REVIEW, _DETAIL, _LEAD_DETAIL}
                assert {mail.private_payload["content"] for mail in replies} == expected
                follow_up_ids = {mail.activation_id for mail in questions}
                notices = [
                    mail for mail in state.mailbox if mail.message_type == "idle_notification"
                ]
                assert len(notices) == 4
                for notice in notices:
                    assert notice.follow_up is (notice.activation_id in follow_up_ids)
                for mail in messages:
                    activation = runs[mail.activation_id]
                    assert mail.assignment_id == activation.assignment_id
                    owner = mail.recipient_member_id or mail.sender_member_id
                    assert activation.member_id == owner
                history = list(await db.scalars(select(TeamMemberMessageRecord)))
                assert {item.activation_id for item in history} == set(runs)
                received = [item.content for item in history if item.role == "user"]
                assert _FOLLOW_UP in str(received) and _LEAD_QUESTION in str(received)
                assert any(item.role == "tool" for item in history)
                calls = list(await db.scalars(select(ToolCallRecord)))
                assert len(calls) == 7 and all(call.status == "succeeded" for call in calls)
                waits = [call for call in calls if call.tool_name == "TeamWait"]
                assert len(waits) == 4
                assert all(
                    call.run_id == launch.turn_id and call.replay == "never" for call in waits
                )
                delegate, = [call for call in calls if call.tool_name == "TeamDelegate"]
                assert delegate.run_id == launch.turn_id and delegate.replay == "never"
                assert delegate.input_args == _DELEGATE.arguments
                letters = [call for call in calls if call.tool_name == "SendMessage"]
                assert len(letters) == 2 and any(call.run_id == launch.turn_id for call in letters)
                review_call, = [call for call in calls if call.run_id in runs]
                assert review_call.agent_id == _MEMBERS[1].agent_id
                if temporary:
                    resident, = await TeamService(db).list_roster(launch.session_id)
                    assert resident.agent_id != _MEMBERS[0].agent_id
                    assert all(item.member_id != resident.id for item in history)
                ids = {item.member_id for item in activations}
                scoped = select(TeamMemberRecord).where(TeamMemberRecord.id.in_(ids))
                expected_scope = launch.turn_id if temporary else None
                assert {m.scope_turn_id for m in await db.scalars(scoped)} == {expected_scope}
                rows = await db.scalars(select(SessionMessage).order_by(SessionMessage.sequence))
                question, *steps, answer = rows
                assert question.content == _QUESTION and _ANSWER in str(answer.content)
                pairs = zip(_REVIEW_STEPS[:-1], steps[::2], steps[1::2], strict=True)
                for call, request, response in pairs:
                    assert request.content == [call.to_dict()] and response.role == "tool"
                    result = ToolResult.from_content(response.content)
                    assert result.tool_call_id == call.id and not result.is_error
            assert len(model.lead_requests) == len(_REVIEW_STEPS)
            assert model.requests[0] is model.lead_requests[0]
            assert model.requests[0].messages[0].text == _QUESTION
            assert model.lead_requests[1].messages[0].text == _QUESTION
            assert _REPORT in model.lead_requests[2].messages[0].text
            assert _REVIEW not in model.lead_requests[2].messages[0].text
            assert _REPORT in model.acceptance and _REVIEW in model.acceptance
            summaries = [_REPORT, "审查通过。已核实筛选条件。"]
            assert [item.report for item in state.members] == summaries
            lead_input = model.requests[-1].messages[0].text
            assert all(lead_input.count(text) == 1 for text in expected)
            notices = await single_slot_store.capture(team_stream_key(launch.session_id))
            notified = {UUID(item["activation_id"]) for _, item in notices.entries}
            assert notified == set(runs)
            for _, item in notices.entries:
                assert item["turn_id"] == str(launch.turn_id)
                assert item["assignment_id"] == str(runs[UUID(item["activation_id"])].assignment_id)
            progress = await single_slot_store.capture(str(launch.turn_id))
            events = [item for _, item in progress.entries]
            assert events[-1]["type"] == "run_end" and events[-1]["status"] == "completed"
            cards = [item for item in events if item["type"] == "collaboration_progress"]
            assert cards and _FOLLOW_UP not in str(cards) and _LEAD_QUESTION not in str(cards)
            assert cards[-1]["data"] == state.model_dump(mode="json")
            stream = turn_follow.subscribe_turn(launch.turn_id)
            snapshot, terminal = [item async for item in stream]
            assert snapshot["state"]["collaboration"] == cards[-1]["data"]
            assert terminal == events[-1]
            stream = turn_follow.subscribe_activation(review_call.run_id)
            snapshot, terminal = [item async for item in stream]
            assert terminal["status"] == snapshot["state"]["status"] == "completed"

    asyncio.run(run())


def test_draft_changed_after_acceptance_replaces_answer_in_stream_and_history(
    monkeypatch: pytest.MonkeyPatch, single_slot_store: LocalRunEventStore,
) -> None:
    """审查和模型验收均认可第 3 版，最终加锁前另一事务已把草稿改到第 4 版。"""
    build_id = uuid4()
    success = "销售首页的日期筛选已完成，当前草稿已通过审查。"
    files = {"package.json": b"{}", "src/App.tsx": b"export const dates = false"}
    source = AsyncMock(return_value=_archive(files))
    monkeypatch.setattr(ApplicationService, "get_development_source", source)
    updated = {**files, "src/App.tsx": b"export const dates = true"}
    workspace = MagicMock()
    workspace.snapshot = AsyncMock(return_value=_archive(updated))
    workspace.saved = AsyncMock()
    open_workspace = MagicMock()
    open_workspace.return_value.__aenter__.return_value = workspace
    monkeypatch.setattr(application_development, "open_workspace", open_workspace)

    async def save_and_build(
        service: ApplicationService, workspace_id: UUID, user_id: UUID,
        application_id: UUID, version_id: UUID, expected_edit_sequence: int,
        source_data: bytes, **kwargs: object,
    ) -> SimpleNamespace:
        # 用同步完成的构建代替外部制品存储与 Worker。两个工具仍读取真实草稿、更新会话基线。
        draft = await service.db.get(ApplicationVersionRecord, version_id)
        assert draft.edit_sequence == expected_edit_sequence == 2
        draft.edit_sequence += 1
        draft.source_artifact_id = uuid4()
        source.return_value = source_data
        now = datetime.now(UTC)
        build = ApplicationBuildRecord(
            id=build_id, application_id=application_id, application_version_id=version_id,
            template_release_id=draft.template_release_id,
            source_artifact_id=draft.source_artifact_id,
            edit_sequence=draft.edit_sequence, input_hash="a" * 64, status="succeeded",
            output_artifact_id=uuid4(), started_at=now, finished_at=now,
        )
        runtime = ApplicationRuntimeRecord(
            application_version_id=version_id, latest_build_id=build_id,
            active_build_id=build_id, status="ready",
        )
        service.db.add_all([build, runtime])
        await service.db.flush()
        return SimpleNamespace(id=version_id, edit_sequence=draft.edit_sequence, build_id=build_id)

    monkeypatch.setattr(ApplicationService, "save_development_source", save_and_build)
    review = TeamPlan(requires_changes=False, tasks=[_CHECK.model_copy(update={"seat": 1})])
    steps = (
        ToolCall("save", "application_save_draft", {}),
        ToolCall("build", "application_wait_for_build", {"build_id": str(build_id)}),
        ToolCall("review", "TeamDelegate", review.model_dump(mode="json")),
        ToolCall("wait", "TeamWait"),
        success,
    )

    async def run() -> None:
        model = _Model(steps, seats=(1,))
        model.report = _REVIEW
        verify = team_collaboration.verify_collaboration_build
        checked: list[bool] = []

        async def edit_then_verify(
            db: AsyncSession, session: SessionView, turn_id: UUID, sequence: int, build: UUID,
        ) -> bool:
            assert success in model.acceptance and _REVIEW in model.acceptance
            assert sequence == 3 and build == build_id
            async with sessions.begin() as editor:
                draft, = await editor.scalars(select(ApplicationVersionRecord))
                assert draft.edit_sequence == 3
                draft.edit_sequence += 1
                draft.source_artifact_id = uuid4()
            current = await verify(db, session, turn_id, sequence, build)
            checked.append(current)
            return current

        monkeypatch.setattr(team_collaboration, "verify_collaboration_build", edit_then_verify)
        question = "请保存销售首页的日期筛选并安排独立复核。"
        running = _running_team(monkeypatch, model, question=question, with_draft=True)
        async with running as (sessions, launch, task):
            await asyncio.wait_for(task, timeout=15)
            assert checked == [False]
            workspace.snapshot.assert_awaited_once()
            workspace.saved.assert_awaited_once_with(3)
            async with sessions() as db:
                draft, = await db.scalars(select(ApplicationVersionRecord))
                assert draft.edit_sequence == 4
                turn = await db.get(SessionTurnRecord, launch.turn_id)
                state = Collaboration.model_validate(turn.collaboration)
                assert turn.status == "completed" and state.phase == "blocked"
                assert state.build_id == build_id and state.members[0].review_build_id == build_id
                assert state.members[0].decision == "accepted"
                messages = select(SessionMessage).order_by(SessionMessage.sequence)
                rows = list(await db.scalars(messages))
                assert all(success not in str(row.content) for row in rows)
                assert rows[-1].id == turn.completed_message_id
                answer = AssistantMessage.from_content(rows[-1].content).text
                assert "已失效" in answer and "重新复核" in answer
            progress = await single_slot_store.capture(str(launch.turn_id))
            events = [item for _, item in progress.entries]
            assert success not in str(events)
            deltas = [item["text"] for item in events if item["type"] == "text_delta"]
            assert "".join(deltas) == answer
            snapshot, terminal = [item async for item in turn_follow.subscribe_turn(launch.turn_id)]
            assert terminal["status"] == "completed"
            assert snapshot["state"]["collaboration"] == state.model_dump(mode="json")
            blocks = snapshot["state"]["main"]["blocks"]
            assert [block["text"] for block in blocks if block["kind"] == "text"] == [answer]

    asyncio.run(run())


def test_lead_continues_and_delegates_while_first_member_is_still_working(
    monkeypatch: pytest.MonkeyPatch, single_slot_store: LocalRunEventStore,
) -> None:
    """产品席位一直占用一个槽，负责人查名单、追加任务并在收尾时让出另一个槽。"""
    monkeypatch.setattr(execution, "_execution_slots", asyncio.BoundedSemaphore(2))
    second_plan = TeamPlan(requires_changes=False, tasks=[_ADDITIONAL])
    second = ToolCall("second", "TeamDelegate", second_plan.model_dump(mode="json"))
    roster = ToolCall("roster", "TeamList")
    interim = "正在核对筛选条件。"

    async def run() -> None:
        model = _Model((_FIRST, (roster, second), interim, _ANSWER))
        model.release_product.clear()
        async with _running_team(monkeypatch, model) as (sessions, launch, task):
            await asyncio.wait_for(model.second_started.wait(), timeout=10)
            assert model.product_started.is_set() and not task.done()
            assert len(model.lead_requests) == 3 and not model.acceptance
            listing, posted = model.lead_requests[2].messages[-2:]
            assert isinstance(listing, ToolResult) and not listing.is_error
            assert isinstance(posted, ToolResult) and not posted.is_error
            assert listing.tool_call_id == roster.id and posted.tool_call_id == second.id
            statuses = {item["name"]: item["status"] for item in json.loads(listing.content)}
            assert statuses == {"产品": "working", "复核": "idle"}
            async with sessions() as db:
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.status == "running"
                state = Collaboration.model_validate(turn.collaboration)
                first, additional = state.members
                assert first.status == "running" and first.report is None
                assert additional.task == _ADDITIONAL.task
                receipts = await TeamService(db).assignment_receipts(launch.turn_id)
                assert set(receipts) == {first.assignment_id, additional.assignment_id}
                assert receipts[first.assignment_id].status == "running"
                calls = list(await db.scalars(select(ToolCallRecord)))
                assert {call.tool_use_id for call in calls} == {_FIRST.id, roster.id, second.id}
                assert all(
                    call.status == "succeeded" and call.run_id == launch.turn_id for call in calls
                )

            model.release_product.set()
            await asyncio.wait_for(task, timeout=15)
            async with sessions() as db:
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.status == "completed"
                state = Collaboration.model_validate(turn.collaboration)
                assert state.phase == "completed" and state.review_round == 0
                assert not state.history and all(item.stage == "work" for item in state.members)
                assert [item.report for item in state.members] == [_REPORT, _DETAIL]
                assert all(item.decision == "accepted" for item in state.members)
                assert not await TeamService(db).active_mailbox_runs(turn.id)
                assert not await db.scalar(select(SubAgentRunRecord.id))
                assert len(state.mailbox) == 4 and all(mail.read for mail in state.mailbox)
            assert len(model.lead_requests) == 4
            final = model.lead_requests[-1].messages[0].text
            for report in (_REPORT, _DETAIL):
                assert final.count(report) == 1 and report in model.acceptance
            assert _ANSWER in model.acceptance and interim not in model.acceptance
            events = await single_slot_store.capture(str(launch.turn_id))
            assert events.entries[-1][1]["status"] == "completed"

    asyncio.run(run())


def test_reassigning_delivered_seat_preserves_both_receipts_and_acceptance(
    monkeypatch: pytest.MonkeyPatch, single_slot_store: LocalRunEventStore,
) -> None:
    """同一轮复用成员，各次正式分工有独立 ID、回执与验收决定。"""
    additional = _ADDITIONAL.model_copy(update={"seat": 1})
    second_plan = TeamPlan(requires_changes=False, tasks=[additional])
    second = ToolCall("second", "TeamDelegate", second_plan.model_dump(mode="json"))
    steps = (
        _FIRST, ToolCall("wait-first", "TeamWait"),
        second, ToolCall("wait-second", "TeamWait"), _ANSWER,
    )

    async def run() -> None:
        model = _Model(steps, seats=(1, 3))
        async with _running_team(monkeypatch, model) as (sessions, launch, task):
            await asyncio.wait_for(task, timeout=15)
            async with sessions() as db:
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.status == "completed"
                state = Collaboration.model_validate(turn.collaboration)
                assert state.phase == "completed" and state.review_round == 0
                first, = state.history
                current, unused = state.members
                assert unused.status == "idle" and unused.decision is None
                assert first.agent_id == current.agent_id == _MEMBERS[0].agent_id
                assert first.assignment_id != current.assignment_id
                assert first.task == _WORK.task and current.task == additional.task
                assert first.decision == current.decision == "accepted"
                assert first.reason == "采纳第 3 项交付" and current.reason == "采纳第 1 项交付"
                assert first.report == _REPORT and current.report == _DETAIL
                receipts = await TeamService(db).assignment_receipts(launch.turn_id)
                assert set(receipts) == {first.assignment_id, current.assignment_id}
                assert receipts[first.assignment_id].report == _REPORT
                assert receipts[current.assignment_id].report == _DETAIL
                assert all(item.attempts == 1 for item in receipts.values())
                runs = list(await db.scalars(select(TeamActivationRecord)))
                assert len(runs) == 2 and runs[0].member_id == runs[1].member_id
                assert all(item.status == "completed" and item.turn_id == turn.id for item in runs)
                assert {str(item.assignment_id) for item in runs} == set(receipts)
                assert len(state.mailbox) == 4
                for activation in runs:
                    mail = [item for item in state.mailbox if item.activation_id == activation.id]
                    kinds = [item.message_type for item in mail]
                    assert kinds == ["assignment", "idle_notification"]
                    assert all(item.read and not item.follow_up for item in mail)
                    assert all(item.assignment_id == activation.assignment_id for item in mail)
            assert len(model.lead_requests) == len(steps)
            first_delivery = model.lead_requests[2].messages[0].text
            assert _REPORT in first_delivery and _DETAIL not in first_delivery
            final = model.lead_requests[-1].messages[0].text
            for report in (_REPORT, _DETAIL):
                assert final.count(report) == 1 and model.acceptance.count(report) == 1
            progress = await single_slot_store.capture(str(launch.turn_id))
            cards = [
                item for _, item in progress.entries if item["type"] == "collaboration_progress"
            ]
            assert cards[-1]["data"] == state.model_dump(mode="json")

    asyncio.run(run())


def test_empty_work_retries_once_and_never_reaches_review_or_acceptance(
    monkeypatch: pytest.MonkeyPatch, single_slot_store: LocalRunEventStore,
) -> None:
    async def run() -> None:
        model = _Model()
        model.report = " "
        async with _running_team(monkeypatch, model) as (sessions, launch, task):
            await asyncio.wait_for(task, timeout=15)
            async with sessions() as db:
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.status == "failed"
                state = Collaboration.model_validate(turn.collaboration)
                assert state.phase == "blocked" and state.review_round == 0
                work, review = state.members
                assert work.attempts == 2 and work.status == "failed" and work.decision is None
                assert review.attempts == 0 and not model.acceptance
                assert len(model.requests) == 4 and len(model.lead_requests) == 2
                assert model.requests[:2] == model.lead_requests
                calls = list(await db.scalars(select(ToolCallRecord)))
                assert {item.tool_name: item.status for item in calls} == {
                    "TeamDelegate": "succeeded", "TeamWait": "failed",
                }
                runs = list(await db.scalars(select(TeamActivationRecord)))
                assert len(runs) == 2 and all(item.status == "failed" for item in runs)
                assert {item.assignment_id for item in runs} == {UUID(work.assignment_id)}
                replies = select(TeamMessageRecord).where(TeamMessageRecord.recipient == "lead")
                errors = list(await db.scalars(replies))
                assert {item.activation_id for item in errors} == {item.id for item in runs}
                assert all(item.message_type == "assignment_failed" for item in errors)
                assert all(item.read_at and not item.private_payload for item in errors)
            progress = await single_slot_store.capture(str(launch.turn_id))
            assert progress.entries[-1][1]["status"] == "failed"

    asyncio.run(run())


def test_cancelling_lead_interrupts_pending_member_without_extra_turn(
    monkeypatch: pytest.MonkeyPatch, single_slot_store: LocalRunEventStore,
) -> None:
    async def run() -> None:
        model = _Model()
        model.release_product.clear()
        async with _running_team(monkeypatch, model) as (sessions, launch, task):
            await asyncio.wait_for(model.product_started.wait(), timeout=10)
            async with sessions() as db:
                cancel = execution.cancel_turn(
                    db, launch.session_id, launch.turn_id, execution.wake,
                )
                termination = await asyncio.wait_for(cancel, timeout=10)
            assert termination.status == "interrupted" and task.done()
            async with sessions() as db:
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.status == "interrupted" and turn.end_reason == "user_cancelled"
                state = Collaboration.model_validate(turn.collaboration)
                assert state.phase == "blocked" and not model.acceptance
                assert all(item.status == "interrupted" for item in state.members)
                activation, = await db.scalars(select(TeamActivationRecord))
                assert activation.status == "interrupted" and activation.finished_at
                assert not await TeamService(db).active_mailbox_runs(turn.id)
                assert execution.local_execution_task(activation.id) is None
            for run_id in (turn.id, activation.id):
                events = await single_slot_store.capture(str(run_id))
                end, = [item for _, item in events.entries if item["type"] == "run_end"]
                assert end["status"] == "interrupted" and end["cancelled"]
            stream = turn_follow.subscribe_turn(launch.turn_id)
            snapshot, terminal = [item async for item in stream]
            progress = await single_slot_store.capture(str(launch.turn_id))
            final_card = progress.entries[-2][1]
            assert final_card["type"] == "collaboration_progress"
            assert final_card["data"] == state.model_dump(mode="json")
            assert snapshot["state"]["collaboration"] == final_card["data"]
            assert terminal["status"] == "interrupted" and terminal["cancelled"]

    asyncio.run(run())
