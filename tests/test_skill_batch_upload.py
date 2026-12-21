from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient

from api import deps
from core.error_handlers import agent_error_handler, validation_error_handler
from core.errors import AgentException
from skill import api as skill_api
from skill.schemas import SkillResponse


class _FakeDatabase:
    @asynccontextmanager
    async def begin_nested(self):
        yield


def _client(monkeypatch):
    app = FastAPI()
    app.include_router(skill_api.router, prefix="/api/skills")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    workspace_id = uuid4()
    actor_id = uuid4()
    app.dependency_overrides[deps.get_db] = lambda: _FakeDatabase()
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    monkeypatch.setattr(skill_api.skill_scripts, "check_write_access", _allow_write)
    return TestClient(app), workspace_id, actor_id


async def _allow_write(*args, **kwargs):
    return None


def _skill(name: str) -> SkillResponse:
    now = "2026-12-20T00:00:00Z"
    return SkillResponse.model_validate(
        {
            "id": str(uuid4()),
            "workspace_id": str(uuid4()),
            "name": name,
            "description": "测试 Skill",
            "version": None,
            "scope": "workspace",
            "is_enabled": True,
            "owner": None,
            "created_at": now,
            "updated_at": now,
        }
    )


def test_skill_upload_accepts_multiple_files_and_keeps_item_errors(monkeypatch) -> None:
    client, _, _ = _client(monkeypatch)

    async def create(_db, _workspace_id, _actor_id, data):
        if data == b"bad":
            raise AgentException.message("bundle 无效", status_code=400, error_code="SKILL_INVALID")
        return _skill("demo-skill")

    monkeypatch.setattr(skill_api.skill_actions, "create_from_zip", create)
    response = client.post(
        "/api/skills/upload",
        files=[
            ("files", ("good.zip", b"good", "application/zip")),
            ("files", ("bad.zip", b"bad", "application/zip")),
        ],
    )

    assert response.status_code == 200
    results = response.json()["data"]
    assert results[0]["filename"] == "good.zip"
    assert results[0]["skill"]["name"] == "demo-skill"
    assert results[0]["error"] is None
    assert results[1]["filename"] == "bad.zip"
    assert results[1]["skill"] is None
    assert results[1]["error"]["error_code"] == "SKILL_INVALID"


def test_skill_upload_keeps_single_file_field_compatible(monkeypatch) -> None:
    client, _, _ = _client(monkeypatch)

    async def create(*_args):
        return _skill("single-skill")

    monkeypatch.setattr(skill_api.skill_actions, "create_from_zip", create)
    response = client.post(
        "/api/skills/upload",
        files={"file": ("single.zip", b"single", "application/zip")},
    )
    assert response.status_code == 200
    assert response.json()["data"][0]["skill"]["name"] == "single-skill"


def test_skill_upload_rejects_empty_and_oversized_batches(monkeypatch) -> None:
    client, _, _ = _client(monkeypatch)
    assert client.post("/api/skills/upload").status_code == 422
    too_many = [("files", (f"{index}.zip", b"x", "application/zip")) for index in range(101)]
    assert client.post("/api/skills/upload", files=too_many).status_code == 422
