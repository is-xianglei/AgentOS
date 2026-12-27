"""应用与本体之间切换上下文时，已排队的任务不能继承另一个工作区或目标。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND
from ontology.exploration import service as exploration
from ontology.exploration.canvas import empty_canvas
from ontology.exploration.schemas import ExplorationState
from ontology.service import OntologyService
from session.contexts import active_context
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_TARGET_KIND,
    TURN_ACTIVE_STATUSES,
    SessionContextRecord,
    SessionRecord,
    SessionTurnRecord,
)
from session.service import SessionService
from tests.test_execution_target_concurrency import (
    CONTEXT_ID,
    SESSION_ID,
    USER_ID,
    WORKFLOW,
    WORKSPACE_ID,
    _database,
)
from workspace.service import WorkspaceService

ONTOLOGY_ID, VERSION_ID, CANVAS_ID = uuid4(), uuid4(), uuid4()


async def _add_canvas(db: AsyncSession) -> SessionContextRecord:
    canvas = empty_canvas()
    canvas["revision"] = 7
    state = ExplorationState(
        ontology_id=ONTOLOGY_ID,
        ontology_name="订单",
        version_id=VERSION_ID,
        version_number="v3",
        canvas=canvas,
        canvas_version=7,
        open_blocking=2,
    )
    context = SessionContextRecord(
        id=CANVAS_ID,
        session_id=SESSION_ID,
        kind=EXPLORATION_KIND,
        target_kind=TARGET_KIND,
        target_id=VERSION_ID,
        state=state.model_dump(mode="json"),
        state_version=2,
        revision=7,
        status="suspended",
    )
    db.add(context)
    await db.flush()
    return context


@pytest.mark.parametrize("status", [*TURN_ACTIVE_STATUSES, "pending_input"])
def test_context_switch_rejects_live_turn_or_pending_input(
    monkeypatch: pytest.MonkeyPatch, status: str,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as setup:
                await _add_canvas(setup)
                service = SessionService(setup)
                if status == "pending_input":
                    await service.repo.add_input(
                        SESSION_ID, USER_ID, "生成报表", [], execution_target=WORKFLOW.to_dict()
                    )
                else:
                    message = await service.add_message(SESSION_ID, "user", "生成报表")
                    turn = SessionTurnRecord(
                        session_id=SESSION_ID,
                        user_id=USER_ID,
                        workspace_id=WORKSPACE_ID,
                        started_message_id=message.id,
                        context_id=CONTEXT_ID,
                        execution_target=WORKFLOW.to_dict(),
                        status=status,
                    )
                    setup.add(turn)

            async with sessions.begin() as finishing:
                if status != "pending_input":
                    # 终态事务先锁轮次。切换事务已锁会话时应直接拒绝，不能反向等轮次锁。
                    await SessionService(finishing).repo.get_turn_for_update(turn.id)
                async with sessions.begin() as db:
                    with pytest.raises(AgentException) as conflict:
                        await exploration.activate_context(
                            db, WORKSPACE_ID, USER_ID, ONTOLOGY_ID, SESSION_ID, CANVAS_ID
                        )
                    assert conflict.value.status_code == 409
                    assert conflict.value.error_code == "session_busy"
                    with pytest.raises(AgentException) as conflict:
                        await SessionService(db).bind_context(
                            SESSION_ID, USER_ID, WORKSPACE_ID,
                            kind=APPLICATION_DEVELOPMENT_KIND,
                            target_kind=APPLICATION_TARGET_KIND,
                            target_id=uuid4(), state={},
                        )
                    assert conflict.value.error_code == "session_busy"
                    assert (await active_context(db, SESSION_ID)).id == CONTEXT_ID
                    assert (await db.get(SessionContextRecord, CANVAS_ID)).status == "suspended"

    asyncio.run(run())


def test_restore_correct_canvas_preserves_revision_and_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            version = SimpleNamespace(id=VERSION_ID, node_kind="draft", lifecycle_status="editing")
            get_version = AsyncMock(return_value=version)
            monkeypatch.setattr(OntologyService, "get_ontology", AsyncMock())
            monkeypatch.setattr(OntologyService, "get_version", get_version)
            monkeypatch.setattr(WorkspaceService, "require_active_membership", AsyncMock())
            monkeypatch.setattr(exploration, "_questions", AsyncMock(return_value=[]))
            monkeypatch.setattr(exploration, "_blocking_open", AsyncMock(return_value=2))
            async with sessions.begin() as setup:
                session = await setup.get(SessionRecord, SESSION_ID)
                session.workflow_id = WORKFLOW.id
                canvas = await _add_canvas(setup)
                saved = dict(canvas.state)
            async with sessions.begin() as db:
                detail = await exploration.activate_context(
                    db, WORKSPACE_ID, USER_ID, ONTOLOGY_ID, SESSION_ID, CANVAS_ID
                )
                assert detail.context.id == CANVAS_ID and detail.editable
                assert detail.context.revision == 7 and detail.context.state_version == 2
                assert detail.canvas["revision"] == 7 and detail.blocking_open == 2
                assert get_version.await_args.args[1] == VERSION_ID
            async with sessions() as db:
                active = await active_context(db, SESSION_ID)
                assert active.id == CANVAS_ID and active.state == saved
                assert (await db.get(SessionContextRecord, CONTEXT_ID)).status == "suspended"
                assert (await db.get(SessionRecord, SESSION_ID)).workflow_id == WORKFLOW.id

    asyncio.run(run())


def test_restore_rejects_wrong_owner_workspace_or_target_without_suspending_draft(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            version = SimpleNamespace(
                id=VERSION_ID, node_kind="draft", lifecycle_status="published"
            )
            get_version = AsyncMock(return_value=version)
            monkeypatch.setattr(OntologyService, "get_ontology", AsyncMock())
            monkeypatch.setattr(OntologyService, "get_version", get_version)
            async with sessions.begin() as db:
                canvas = await _add_canvas(db)
                cases = (
                    (WORKSPACE_ID, uuid4(), ONTOLOGY_ID, CANVAS_ID, 403),
                    (uuid4(), USER_ID, ONTOLOGY_ID, CANVAS_ID, 403),
                    (WORKSPACE_ID, USER_ID, uuid4(), CANVAS_ID, 404),
                    (WORKSPACE_ID, USER_ID, ONTOLOGY_ID, CONTEXT_ID, 404),
                    (WORKSPACE_ID, USER_ID, ONTOLOGY_ID, uuid4(), 404),
                    (WORKSPACE_ID, USER_ID, ONTOLOGY_ID, CANVAS_ID, 409),
                )
                for workspace, user, ontology, context, status in cases:
                    with pytest.raises(AgentException) as rejected:
                        await exploration.activate_context(
                            db, workspace, user, ontology, SESSION_ID, context
                        )
                    assert rejected.value.status_code == status
                get_version.assert_awaited_once()
                assert canvas.status == "suspended"
                canvas.status = "closed"
                await db.flush()
                with pytest.raises(AgentException) as closed:
                    await exploration.activate_context(
                        db, WORKSPACE_ID, USER_ID, ONTOLOGY_ID, SESSION_ID, CANVAS_ID
                    )
                assert closed.value.error_code == "exploration_context_not_found"
                await SessionService(db).archive(SESSION_ID, USER_ID, WORKSPACE_ID)
                with pytest.raises(AgentException) as archived:
                    await exploration.activate_context(
                        db, WORKSPACE_ID, USER_ID, ONTOLOGY_ID, SESSION_ID, CANVAS_ID
                    )
                assert archived.value.error_code == "session_archived"
                assert (await active_context(db, SESSION_ID)).id == CONTEXT_ID

    asyncio.run(run())
