"""协作只读材料须受当前轮次、版本、权限和单个成员分工约束。"""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from application.actions import _archive
from application.definition import ApplicationDefinition, RuntimeCapabilities
from application.runtime_service import ApplicationRuntimeService
from application.service import ApplicationDevelopmentContext, ApplicationService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.bootstrap import builtin_harness
from harness.domain.messages import ArtifactReference, UserMessage
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND
from ontology.exploration.schemas import ExplorationState
from ontology.service import OntologyService
from runtime.collaboration_context import (
    CollaborationContext,
    load_collaboration_context,
    verify_collaboration_build,
)
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
)
from session.schemas import ApplicationPageContext
from session.service import (
    ApplicationInputView,
    SessionContextView,
    SessionService,
    SessionView,
    TurnContext,
)


class _Case:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        builtin_harness()
        self.db = AsyncMock(spec=AsyncSession)
        self.session = SessionView(
            id=uuid4(), title="任务", status="running", user_id=uuid4(), workspace_id=uuid4(),
            agent_id=None, workflow_id=None, team_definition_id=uuid4(), model_name=None,
            model_provider_id=None, thinking_effort="fast", extra=None, system_prompt=None,
        )
        self.turn_id = uuid4()
        self.context = SessionContextView(
            id=uuid4(), session_id=self.session.id, kind=APPLICATION_DEVELOPMENT_KIND,
            target_kind=APPLICATION_TARGET_KIND, target_id=uuid4(), state={},
            state_version=1, status="active",
        )
        self.require_context = AsyncMock(return_value=self.context)
        self.permission = AsyncMock()
        self.inputs = AsyncMock(return_value=[])
        artifact = ArtifactReference(uuid4(), "交互说明.pdf", "application/pdf")
        self.original = UserMessage("重构这个应用", (artifact,))
        blocks = [
            {"kind": "thinking", "text": "不可交给成员的思考"},
            {"kind": "text", "text": "已开发员工列表"},
        ]
        history = [
            {"role": "user", "content": "开发 HR 应用"},
            {"role": "tool", "content": {"output": "内部工具数据"}},
            {"role": "assistant", "content": blocks},
        ]
        answer = {
            "tool_use_id": "clarify", "tool_name": "AskUserQuestion",
            "output": "同时优化样式", "is_error": False,
        }
        current = [
            {"role": "user", "content": "主线钩子附加数据"},
            {"role": "tool", "content": answer},
        ]
        transcript = TurnContext(history, current, None, None)
        turn = SimpleNamespace(
            session_id=self.session.id, user_id=self.session.user_id,
            workspace_id=self.session.workspace_id, context_id=None, status="running",
        )
        self.turn = turn
        self.target = ApplicationDevelopmentContext(
            application_id=uuid4(), name="HR 人事管理台", description="员工与部门",
            application_version_id=self.context.target_id, edit_sequence=5, latest_build_id=uuid4(),
            template_version="1.0.0", runtime_sdk_version="1.0.1",
            ontology_release_ids=(uuid4(),), definition=ApplicationDefinition(),
            protected_files=("src/private.ts",),
        )
        self.draft = AsyncMock(return_value=self.target)
        self.build = AsyncMock(return_value=SimpleNamespace(status="succeeded"))
        self.dirty = AsyncMock(return_value=False)
        files = {
            "package.json": b"{}",
            "src/App.tsx": b"export const employee = 1",
            "src/App.css": b".list { color: gray }",
            "src/private.ts": b"protected",
            ".env": b"ignored",
            "src/.hidden.ts": b"ignored",
            "src/data.json": b"ignored",
        }
        self.source = AsyncMock(return_value=_archive(files))
        monkeypatch.setattr(AuthorizationService, "require", self.permission)
        monkeypatch.setattr(SessionService, "get_turn_required", AsyncMock(return_value=turn))
        monkeypatch.setattr(SessionService, "require_turn_context", self.require_context)
        monkeypatch.setattr(SessionService, "turn_context", AsyncMock(return_value=transcript))
        question = AsyncMock(return_value=self.original)
        monkeypatch.setattr(SessionService, "started_message", question)
        monkeypatch.setattr(SessionService, "application_inputs", self.inputs)
        monkeypatch.setattr(ApplicationService, "get_development_context", self.draft)
        monkeypatch.setattr(ApplicationService, "get_development_source", self.source)
        monkeypatch.setattr(ApplicationService, "get_draft_build", self.build)
        monkeypatch.setattr(ApplicationService, "workspace_dirty", self.dirty)

    def load(
        self, kind: str | None = APPLICATION_DEVELOPMENT_KIND, *, paths: tuple[str, ...] = ()
    ) -> CollaborationContext:
        operation = load_collaboration_context(
            self.db, session=self.session, turn_id=self.turn_id, context_kind=kind, paths=paths
        )
        return asyncio.run(operation)


def test_context_reads_authorized_draft_once_and_restricts_each_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    packet = case.load()
    session = case.session
    case.require_context.assert_awaited_once_with(
        session.id, case.turn_id, session.user_id, session.workspace_id,
        APPLICATION_DEVELOPMENT_KIND, lock=False,
    )
    case.permission.assert_awaited_once_with(
        session.workspace_id, session.user_id, Permission.APPLICATION_READ
    )
    assert packet.question is case.original
    assert packet.edit_sequence == 5 and packet.build_id == case.target.latest_build_id
    assert packet.build_status == "succeeded"
    assert packet.team_evidence and packet.team_evidence.clarification_id == "clarify"
    assert "HR 人事管理台" in packet.materials and "员工与部门" in packet.materials
    assert str(case.context.target_id) in packet.materials
    assert set(packet.available_paths) == {"src/App.tsx", "src/App.css", "package.json"}
    assert set(packet.paths) == set(packet.available_paths)
    assert "protected" not in packet.materials and "ignored" not in packet.materials
    logic = packet.for_member("核对员工逻辑", paths=("src/App.tsx",))
    assert "重构这个应用" in logic.text and "核对员工逻辑" in logic.text
    assert "employee" in logic.text and ".list" not in logic.text and "App.css" not in logic.text
    assert logic.artifacts == case.original.artifacts
    missing = packet.for_member(paths=("src/private.ts",))
    assert "源码缺失" in missing.text and "employee" not in missing.text
    case.source.assert_awaited_once_with(
        session.workspace_id, session.user_id, case.target.application_id, case.context.target_id, 5
    )


@pytest.mark.parametrize("change", ["none", "revision", "build", "status", "missing", "dirty"])
def test_acceptance_rechecks_active_draft_under_lock_without_loading_source(
    monkeypatch: pytest.MonkeyPatch, change: str,
) -> None:
    case = _Case(monkeypatch)
    session = case.session
    expected = case.target
    if change == "revision":
        case.draft.return_value = replace(expected, edit_sequence=6)
    if change == "build":
        case.draft.return_value = replace(expected, latest_build_id=uuid4())
    if change == "status":
        case.build.return_value = SimpleNamespace(status="failed")
    if change == "missing":
        case.build.return_value = None
    if change == "dirty":
        case.dirty.return_value = True
    assert expected.latest_build_id
    verified = asyncio.run(verify_collaboration_build(
        case.db, session, case.turn_id, expected.edit_sequence, expected.latest_build_id
    ))
    assert verified == (change == "none")
    case.require_context.assert_awaited_once_with(
        session.id, case.turn_id, session.user_id, session.workspace_id,
        APPLICATION_DEVELOPMENT_KIND, lock=False,
    )
    case.permission.assert_awaited_once_with(
        session.workspace_id, session.user_id, Permission.APPLICATION_READ
    )
    case.draft.assert_awaited_once_with(
        session.workspace_id, session.user_id, None, case.context.target_id, lock=True
    )
    if change in ("revision", "build"):
        case.dirty.assert_not_awaited()
    else:
        case.dirty.assert_awaited_once_with(expected.application_version_id)
    if change in ("revision", "build", "dirty"):
        case.build.assert_not_awaited()
    else:
        case.build.assert_awaited_once_with(
            session.workspace_id, session.user_id, expected.application_id,
            expected.application_version_id, expected.latest_build_id,
        )
    case.source.assert_not_awaited()
    case.db.commit.assert_not_awaited()


def test_reloading_for_review_uses_new_build_and_cannot_widen_files(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    original = case.load()
    updated = replace(case.target, edit_sequence=6, latest_build_id=uuid4())
    case.draft.return_value = updated
    case.build.return_value = SimpleNamespace(status="running")
    files = {"package.json": b"{}", "src/App.tsx": b"patched", "src/App.css": b"other"}
    case.source.return_value = _archive(files)
    review = case.load(paths=("src/App.tsx",))
    assert review.edit_sequence == 6 and review.build_id == updated.latest_build_id
    assert review.build_status == "running" and original.build_status == "succeeded"
    assert "patched" in review.materials and "patched" not in original.materials
    assert review.available_paths == ("src/App.tsx",)
    assert "other" not in review.for_member(paths=("src/App.css",)).text


def test_cap_source_budget_and_flag_omissions(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)
    files = {"package.json": b"{}", "src/App.tsx": b"START" + b"x" * 100_000 + b"END"}
    for index in range(12):
        files[f"src/part-{index}.ts"] = b"export const usePart = 1"
    case.source.return_value = _archive(files)
    packet = case.load()
    assert "START" in packet.materials and "END" in packet.materials
    assert "截断" in packet.materials and "未提供正文" in packet.materials
    assert len(packet.materials) < 36_000
    assert len(packet.paths) == 8
    assert len(packet.available_paths) == len(files)
    member = packet.for_member(paths=("src/part-9.ts",))
    assert "usePart" in member.text and "START" not in member.text


def test_ordinary_chat_preserves_visible_history_and_clarifications(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    packet = case.load(None)
    message = packet.for_member()
    assert message.artifacts == case.original.artifacts
    for text in ("已开发员工列表", "开发 HR 应用", "同时优化样式", "重构这个应用"):
        assert text in message.text
    for text in ("内部工具数据", "主线钩子附加数据", "不可交给成员的思考"):
        assert text not in message.text
    case.turn.context_id = uuid4()
    with pytest.raises(AgentException, match="协作上下文已变化"):
        case.load(None)
    case.source.assert_not_awaited()


def test_unauthorized_draft_never_downloads_source(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)
    case.permission.side_effect = AgentException.message("无权读取", status_code=403)
    with pytest.raises(AgentException, match="无权读取"):
        case.load()
    case.draft.assert_not_awaited()
    case.source.assert_not_awaited()


def test_runtime_only_uses_this_turn_authorized_page(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)
    case.require_context.return_value = replace(case.context, kind=APPLICATION_RUNTIME_KIND)
    page = ApplicationPageContext(
        application_version_id=case.context.target_id, build_id=uuid4(),
        page_instance_id=uuid4(), state_version=3, route="/staff", filters={"team": "设计"},
    )
    case.inputs.return_value = [ApplicationInputView(uuid4(), "client-1", "分析当前页面", page)]
    access = SimpleNamespace(
        application_version_id=page.application_version_id, application_id=uuid4(),
        build_id=page.build_id, mode="production", capabilities=RuntimeCapabilities(),
    )
    validate = AsyncMock(return_value=access)
    monkeypatch.setattr(ApplicationRuntimeService, "resolve", AsyncMock(return_value=access))
    monkeypatch.setattr(ApplicationRuntimeService, "validate_application_context", validate)
    packet = case.load(APPLICATION_RUNTIME_KIND)
    assert "/staff" in packet.materials and "设计" in packet.materials
    assert "client-1" in packet.materials and packet.build_id == page.build_id
    session = case.session
    validate.assert_awaited_once_with(session.workspace_id, session.user_id, session.id, page)
    validate.side_effect = AgentException.message("访问权限已撤销", status_code=403)
    with pytest.raises(AgentException, match="访问权限已撤销"):
        case.load(APPLICATION_RUNTIME_KIND)
    case.source.assert_not_awaited()


def test_development_review_excludes_previous_preview(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)
    page = ApplicationPageContext(
        application_version_id=case.context.target_id, build_id=case.target.latest_build_id,
        page_instance_id=uuid4(), state_version=1, route="/preview",
    )
    case.inputs.return_value = [ApplicationInputView(uuid4(), "client-1", "修改当前页面", page)]
    validate = AsyncMock(return_value=case.target)
    monkeypatch.setattr(ApplicationRuntimeService, "validate_application_context", validate)
    assert "/preview" in case.load().materials
    for build_id in (uuid4(), None):
        case.draft.return_value = replace(case.target, edit_sequence=6, latest_build_id=build_id)
        assert "/preview" not in case.load().materials
    validate.assert_awaited_once()


def test_ontology_view_revalidates_editable_canvas_version(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)
    canvas = {"objects": [{"id": 1, "name": "employee"}], "revision": 8}
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="人事", version_id=case.context.target_id,
        version_number="3.1", canvas_version=8, canvas=canvas,
    )
    case.require_context.return_value = replace(
        case.context, kind=EXPLORATION_KIND, target_kind=TARGET_KIND, state=state.model_dump(),
    )
    version = SimpleNamespace(
        id=state.version_id, version_number="3.1", node_kind="draft", lifecycle_status="editing"
    )
    monkeypatch.setattr(OntologyService, "get_ontology", AsyncMock())
    monkeypatch.setattr(OntologyService, "get_version", AsyncMock(return_value=version))
    packet = case.load(EXPLORATION_KIND)
    assert '"canvas_version": 8' in packet.materials and "employee" in packet.materials
    case.permission.assert_awaited_once_with(
        case.session.workspace_id, case.session.user_id, Permission.ONTOLOGY_READ
    )
    version.id = uuid4()
    with pytest.raises(AgentException, match="目标版本已变化"):
        case.load(EXPLORATION_KIND)
