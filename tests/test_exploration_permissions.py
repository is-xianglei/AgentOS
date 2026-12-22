"""探索详情和写入使用一致的会话与版本权限。"""

import asyncio
from dataclasses import dataclass
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from database import registry as _registry  # noqa: F401
from ontology.exploration import service as exploration
from ontology.exploration.schemas import ExplorationState
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.service import OntologyService
from session.models import SessionContextRecord, SessionRecord
from session.service import SessionService


@dataclass
class ExplorationFixture:
    db: AsyncMock
    actor_id: UUID
    workspace_id: UUID
    session: SessionRecord
    context: SessionContextRecord
    ontology: OntologyRecord
    version: OntologyVersionRecord

    def args(self) -> tuple[AsyncSession, UUID, UUID, UUID, UUID]:
        return (
            self.db,
            self.workspace_id,
            self.actor_id,
            self.ontology.id,
            self.session.id,
        )


@pytest.fixture
def scope(monkeypatch: pytest.MonkeyPatch) -> ExplorationFixture:
    db = AsyncMock(spec=AsyncSession)
    actor_id, workspace_id, ontology_id, version_id, session_id = (uuid4() for _ in range(5))
    session = SessionRecord(
        id=session_id,
        title="业务澄清",
        user_id=actor_id,
        workspace_id=workspace_id,
        lifecycle="active",
    )
    state = ExplorationState(
        ontology_id=ontology_id,
        ontology_name="采购",
        version_id=version_id,
        version_number="1.1",
    )
    context = SessionContextRecord(
        id=uuid4(),
        session_id=session_id,
        kind=exploration.EXPLORATION_KIND,
        target_kind=exploration.TARGET_KIND,
        target_id=version_id,
        status="active",
        state=state.model_dump(mode="json"),
        state_version=1,
        revision=0,
    )
    ontology = OntologyRecord(id=ontology_id, workspace_id=workspace_id, name="采购")
    version = OntologyVersionRecord(id=version_id, node_kind="draft", lifecycle_status="editing")

    async def latest_context(_db: AsyncSession, _session_id: UUID) -> SessionContextRecord:
        return context

    async def active_context(_db: AsyncSession, _session_id: UUID) -> SessionContextRecord | None:
        return context if context.status == "active" else None

    monkeypatch.setattr(SessionService, "require_read_access", AsyncMock(return_value=session))
    monkeypatch.setattr(SessionService, "get_required", AsyncMock(return_value=session))
    monkeypatch.setattr(SessionService, "status_of", AsyncMock(return_value="idle"))
    monkeypatch.setattr(
        "session.service.WorkspaceService.is_active_member", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(exploration, "_latest_context", latest_context)
    monkeypatch.setattr(exploration, "active_context", active_context)
    monkeypatch.setattr(exploration, "_questions", AsyncMock(return_value=[]))
    monkeypatch.setattr(exploration, "_blocking_open", AsyncMock(return_value=0))
    monkeypatch.setattr(OntologyService, "get_ontology", AsyncMock(return_value=ontology))
    monkeypatch.setattr(OntologyService, "get_version", AsyncMock(return_value=version))
    return ExplorationFixture(db, actor_id, workspace_id, session, context, ontology, version)


@pytest.mark.parametrize(
    ("state", "editable"),
    [
        ("owner", True),
        ("shared", False),
        ("archived", False),
        ("suspended", False),
        ("released", False),
        ("trial_ready", False),
    ],
)
def test_exploration_detail_only_marks_writable_draft_editable(
    scope: ExplorationFixture, state: str, editable: bool
) -> None:
    if state == "shared":
        scope.session.user_id = uuid4()
    elif state == "archived":
        scope.session.lifecycle = "archived"
    elif state == "suspended":
        scope.context.status = "suspended"
    elif state == "released":
        scope.version.node_kind = "release"
        scope.version.lifecycle_status = "released"
    elif state == "trial_ready":
        scope.version.lifecycle_status = "trial_ready"

    detail = asyncio.run(exploration.session_detail(*scope.args()))

    assert detail.editable is editable
    assert detail.context.target_id == scope.version.id
    assert detail.context.status == scope.context.status
    assert detail.canvas["revision"] == 0


@pytest.mark.parametrize(
    "action",
    ["resolve_question", "generate_session_document", "generate_session_draft",
     "apply_session_draft"],
)
@pytest.mark.parametrize(
    ("state", "status"),
    [("shared", 403), ("archived", 409), ("suspended", 404)],
)
def test_exploration_write_rejects_read_only_context(
    scope: ExplorationFixture, state: str, status: int, action: str
) -> None:
    if state == "shared":
        scope.session.user_id = uuid4()
    elif state == "archived":
        scope.session.lifecycle = "archived"
    else:
        scope.context.status = "suspended"

    kwargs: dict[str, str | UUID] = {}
    if action == "resolve_question":
        kwargs = {"question_id": uuid4(), "answer": "按订单拆分"}
    elif action == "apply_session_draft":
        kwargs = {"draft_id": uuid4()}

    call = getattr(exploration, action)
    with pytest.raises(AgentException) as caught:
        asyncio.run(call(*scope.args(), **kwargs))

    assert caught.value.status_code == status
    scope.db.execute.assert_not_awaited()
    scope.db.flush.assert_not_awaited()


def test_exploration_rejects_question_and_document_writes_after_release(
    scope: ExplorationFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    scope.version.node_kind = "release"
    scope.version.lifecycle_status = "released"
    generate = AsyncMock()
    monkeypatch.setattr(exploration, "generate_document", generate)

    coroutine = exploration.resolve_question(*scope.args(), uuid4(), "按订单拆分")
    with pytest.raises(AgentException) as question_error:
        asyncio.run(coroutine)
    with pytest.raises(AgentException) as document_error:
        asyncio.run(exploration.generate_session_document(*scope.args()))

    assert question_error.value.error_code == "exploration_target_not_editable"
    assert document_error.value.error_code == "exploration_target_not_editable"
    generate.assert_not_awaited()
    scope.db.scalars.assert_not_awaited()
    scope.db.flush.assert_not_awaited()
