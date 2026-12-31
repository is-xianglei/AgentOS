"""工作台与探索工具共用草稿生成服务，各自管理推理前的事务边界。"""

import asyncio
import json
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db, get_model_resolver
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness import bootstrap
from harness.app.ports import ModelResolver
from harness.domain.tool import ToolCallKey, ToolContext
from ontology.exploration import EXPLORATION_KIND, EXPLORATION_TOOLS, api, service, tools
from ontology.exploration.schemas import ExplorationDraftItem
from runtime.execution import commit_tool_batch
from session.contexts import require_context_kind
from session.service import SessionService


@pytest.fixture
def draft() -> ExplorationDraftItem:
    warnings = [f"待澄清事项 {index}" for index in range(7)]
    diagnostics = [{"code": "invalid_field", "name": f"sensor_{i}"} for i in range(6)]
    coverage = {"compile_ready": False, "actions": {"total": 2, "passed": 0}}
    return ExplorationDraftItem(
        id=uuid7(),
        context_id=uuid7(),
        version=1,
        document_id=uuid7(),
        status="pending",
        canvas_fingerprint="canvas",
        created_count=2,
        skipped_count=0,
        warning_count=len(warnings),
        conflict_count=0,
        target_version_id=None,
        stale=False,
        created_at=None,
        snapshot={},
        warnings=warnings,
        diagnostics=diagnostics,
        coverage=coverage,
        reused_items=[{"name": "wheel", "kind": "actor"}],
        model_notes=["候选配置仍需复核"],
    )


@pytest.mark.parametrize(
    "selection",
    [
        {},
        {"model_provider_id": uuid7(), "thinking_effort": "high"},
        {"model_provider_id": None},
        {"thinking_effort": "fast"},
    ],
)
def test_draft_api_preserves_explicit_session_model_selection(
    monkeypatch: pytest.MonkeyPatch,
    draft: ExplorationDraftItem,
    selection: dict[str, object],
) -> None:
    app = FastAPI()
    app.include_router(api.router)
    db = Mock(spec=AsyncSession)
    user = SimpleNamespace(id=uuid7())
    workspace_id, ontology_id, session_id = uuid7(), uuid7(), uuid7()
    models = Mock(spec=ModelResolver)
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_active_user] = lambda: user
    app.dependency_overrides[get_current_workspace_id] = lambda: workspace_id
    app.dependency_overrides[get_model_resolver] = lambda: models
    generate = AsyncMock(return_value=draft)
    monkeypatch.setattr(service, "generate_session_draft", generate)

    path = f"/{ontology_id}/exploration/sessions/{session_id}/drafts"
    body = {"document_id": str(draft.document_id), **selection}
    with TestClient(app) as client:
        response = client.post(path, json=jsonable_encoder(body))

    assert response.status_code == 200
    assert response.json()["data"] == draft.model_dump(mode="json")
    generate.assert_awaited_once_with(
        db,
        workspace_id,
        user.id,
        ontology_id,
        session_id,
        draft.document_id,
        models=models,
        model_options=selection or None,
        before_inference=db.commit,
    )
    db.commit.assert_not_awaited()


@pytest.mark.parametrize("authorized", [True, False])
def test_draft_tool_checks_permission_before_resolving_models(
    monkeypatch: pytest.MonkeyPatch,
    draft: ExplorationDraftItem,
    authorized: bool,
) -> None:
    kind = require_context_kind(EXPLORATION_KIND)
    assert set(EXPLORATION_TOOLS).issubset({tool.name for tool in kind.tools})
    assert not bootstrap.platform_tool_set().names.intersection(EXPLORATION_TOOLS)
    tool = next(tool for tool in kind.tools if tool.name == "generate_draft")
    turn_id = uuid7()
    ctx = ToolContext(
        session_id=uuid7(),
        db=Mock(spec=AsyncSession),
        turn_id=turn_id,
        workspace_id=uuid7(),
        user_id=uuid7(),
        profile="lead",
        call=ToolCallKey(turn_id, "lead", "test-call"),
    )
    context = SimpleNamespace(id=draft.context_id, session_id=ctx.session_id, kind=kind.key)
    lookup = AsyncMock(return_value=draft.context_id)
    monkeypatch.setattr(SessionService, "require_turn_context_id", lookup)
    monkeypatch.setattr(SessionService, "require_write_access", AsyncMock())
    monkeypatch.setattr(tools, "active_context", AsyncMock(return_value=context))
    require = AsyncMock()
    monkeypatch.setattr(AuthorizationService, "require", require)
    models = Mock(spec=ModelResolver)
    factory = Mock(return_value=models)
    monkeypatch.setattr(bootstrap.Harness, "model_resolver", factory)
    generate = AsyncMock(return_value=draft)
    monkeypatch.setattr(service, "generate_draft", generate)
    args = {"document_id": str(draft.document_id)}

    if not authorized:
        require.side_effect = AgentException.message("无本体写权限", status_code=403)
        with pytest.raises(AgentException, match="无本体写权限"):
            asyncio.run(tool.execute(args, ctx))
        factory.assert_not_called()
        generate.assert_not_awaited()
    else:
        result = asyncio.run(tool.execute(args, ctx))
        receipt = json.loads(result.text)
        assert receipt["warnings"] == draft.warnings[:5]
        assert receipt["coverage"] == draft.coverage
        assert receipt["diagnostics"] == draft.diagnostics[:5]
        assert receipt["diagnostic_count"] == 6
        assert receipt["reused_count"] == 1
        assert receipt["warning_count"] == len(draft.warnings)
        factory.assert_called_once_with()
        callback = generate.await_args.kwargs["before_inference"]
        assert isinstance(callback, partial)
        assert callback.func is commit_tool_batch
        assert callback.args == (ctx.db,)
        generate.assert_awaited_once_with(
            ctx.db,
            context,
            ctx.user_id,
            draft.document_id,
            workspace_id=ctx.workspace_id,
            turn_id=ctx.turn_id,
            models=models,
            before_inference=callback,
        )
    require.assert_awaited_once_with(ctx.workspace_id, ctx.user_id, Permission.ONTOLOGY_WRITE)


@pytest.mark.parametrize("section", ["diagnostics", "model_notes", "reused_items"])
def test_draft_detail_separates_model_notes_diagnostics_and_reuse(
    monkeypatch: pytest.MonkeyPatch,
    draft: ExplorationDraftItem,
    section: str,
) -> None:
    monkeypatch.setattr(tools, "_read_review_context", AsyncMock())
    monkeypatch.setattr(service, "draft_detail", AsyncMock(return_value=draft))
    ctx = ToolContext(session_id=uuid7(), db=Mock(spec=AsyncSession))
    args = tools.GetDraftDetailInput(draft_id=draft.id, section=section, limit=2)
    receipt = json.loads(asyncio.run(tools.GetDraftDetailTool().run(args, ctx)))
    assert receipt["coverage"] == draft.coverage
    assert receipt["items"] == getattr(draft, section)[:2]
    assert receipt["total"] == len(getattr(draft, section))
