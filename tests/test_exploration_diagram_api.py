"""图示读取沿用画布访问范围，输出与对话工具共用的 Mermaid 渲染结果。"""

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from core.error_handlers import agent_error_handler, validation_error_handler
from core.errors import AgentException
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND, api, diagrams, service
from ontology.exploration.canvas import normalize_canvas
from ontology.exploration.schemas import ExplorationState
from session.models import SessionContextRecord
from session.service import SessionService


class TestDiagramApi:
    @pytest.fixture(autouse=True)
    def setup(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.user = SimpleNamespace(id=uuid7())
        self.workspace_id, self.ontology_id, self.session_id = uuid7(), uuid7(), uuid7()
        self.path = f"/{self.ontology_id}/exploration/sessions/{self.session_id}/diagram"
        state_field = {
            "name": "status", "display_name": "状态", "type_hint": "enum",
            "enum": ["待审批", "已通过"],
        }
        step = {"seq": 1, "name": "受理", "actor": "manager"}
        behavior = {
            "name": "approve", "object": "form", "actor": "manager",
            "from_state": "待审批", "to_state": "已通过",
        }
        canvas = {
            "objects": [{"name": "form", "display_name": "申请单", "attributes": [state_field]}],
            "actors": [{"name": "manager", "display_name": "经理", "kind": "role"}],
            "behaviors": [behavior],
            "processes": [
                {"name": "review", "steps": [step, {"seq": 2, "name": "审批"}]},
                {"name": "cancel", "steps": [{"seq": 1, "name": "撤销"}]},
            ],
            "scenarios": [{"name": "leave", "steps": ["整日请假"], "actors": ["manager"]}],
        }
        self.canvas = normalize_canvas(canvas, revision=8)
        state = ExplorationState(
            ontology_id=self.ontology_id, ontology_name="人事", version_id=uuid7(),
            version_number="0.1", canvas=self.canvas, canvas_version=8,
        )
        self.context = SessionContextRecord(
            id=uuid7(), session_id=self.session_id, kind=EXPLORATION_KIND,
            target_kind=TARGET_KIND, state=state.model_dump(mode="json"),
        )
        self.read_access = AsyncMock()
        self.latest = AsyncMock(return_value=self.context)
        monkeypatch.setattr(SessionService, "require_read_access", self.read_access)
        monkeypatch.setattr(service, "_latest_context", self.latest)
        self.db = Mock(spec=AsyncSession)
        app = FastAPI()
        app.include_router(api.router)
        app.add_exception_handler(AgentException, agent_error_handler)
        app.add_exception_handler(RequestValidationError, validation_error_handler)
        app.dependency_overrides[get_current_active_user] = lambda: self.user
        app.dependency_overrides[get_current_workspace_id] = lambda: self.workspace_id
        app.dependency_overrides[get_db] = lambda: self.db
        self.client = TestClient(app)

    @pytest.mark.parametrize(
        ("kind", "name", "expected"),
        [
            ("er", None, "erDiagram"),
            ("flow", "review", "受理"),
            ("flow", "leave", "整日请假"),
            ("state", "申请单", "已通过"),
            ("sequence", None, "经理"),
        ],
    )
    def test_diagram_is_read_only(self, kind: str, name: str | None, expected: str) -> None:
        endpoint = api.get_exploration_diagram
        permission = required_permission(endpoint.__module__, endpoint.__name__)
        assert permission == Permission.ONTOLOGY_READ
        before = deepcopy(self.context.state)
        params = {"kind": kind}
        if name:
            params["name"] = name
        response = self.client.get(self.path, params=params)
        assert response.status_code == 200
        mermaid = diagrams.render(self.canvas, kind, name)
        assert expected in mermaid
        data = {"mermaid": mermaid, "canvas_version": 8}
        assert response.json() == {"data": data, "error": None, "request_id": None}
        self.read_access.assert_awaited_once_with(self.session_id, self.user.id, self.workspace_id)
        self.latest.assert_awaited_once_with(self.db, self.session_id)
        assert self.context.state == before
        self.db.flush.assert_not_awaited()
        self.db.commit.assert_not_awaited()

    @pytest.mark.parametrize(
        ("params", "status", "code"),
        [
            ({"kind": "unknown"}, 422, "REQUEST_VALIDATION_FAILED"),
            ({"kind": "flow"}, 422, "exploration_diagram_target_required"),
            ({"kind": "state", "name": "unknown"}, 404, "exploration_diagram_target_missing"),
        ],
    )
    def test_invalid_kind_or_target(self, params: dict[str, str], status: int, code: str) -> None:
        response = self.client.get(self.path, params=params)
        assert response.status_code == status
        assert response.json()["data"] is None
        assert response.json()["error"]["error_code"] == code

    def test_denied_session_does_not_read_canvas(self) -> None:
        self.read_access.side_effect = AgentException.message("无权查看会话", status_code=403)
        response = self.client.get(self.path, params={"kind": "er"})
        assert response.status_code == 403
        self.latest.assert_not_awaited()

    def test_session_must_belong_to_requested_ontology(self) -> None:
        self.context.state["ontology_id"] = str(uuid7())
        response = self.client.get(self.path, params={"kind": "er"})
        assert response.status_code == 404
        assert response.json()["error"]["error_code"] == "exploration_context_not_found"
