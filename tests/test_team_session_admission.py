"""Team 会话的准入：发消息接口的三方互斥与不能切换、Session 准入写列、拒绝极速模式、
AgentService 分发，以及主运行时在准入事务里取名单、建会话、预建运行时团队的顺序。

数据库与协作 Service 全部打桩；预建团队与整体回滚的真实行为见 tests/test_team_seed_pg.py。
"""

from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from core.errors import AgentException
from harness.app.agent_service import AgentService, ExecutionHandle
from runtime import agent as agent_module
from runtime.agent import AgentRuntime
from session import api as session_api
from session.schemas import SessionSendMessageRequest
from session.service import SessionService
from tests.fixtures.run_sync_session import RunSyncSession

pytestmark = pytest.mark.anyio

_HANDLE = ExecutionHandle(turn_id=uuid4(), session_id=77, start_offset=0, start_cursor="0-0")
_USER = SimpleNamespace(id=3)
_WORKSPACE_ID = 2


@dataclass
class _ChatRecorder:
    """AgentService 替身：只记下 chat 的入参。"""

    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = field(default_factory=list)

    async def chat(self, *args: Any, **kwargs: Any) -> ExecutionHandle:
        self.calls.append((args, kwargs))
        return _HANDLE


def _install_session_lookup(monkeypatch: pytest.MonkeyPatch, session: Any) -> None:
    async def require_write_access(self: Any, session_id: int, user_id: int, workspace_id: int):
        return session

    monkeypatch.setattr(SessionService, "require_write_access", require_write_access)
    # SSE 跟随与本测试无关，直接返回执行句柄。
    monkeypatch.setattr(session_api, "follow_execution", lambda handle: handle)
    monkeypatch.setattr(session_api, "sse_response", lambda handle: handle)


async def _send(body: dict[str, Any], chat: _ChatRecorder) -> Any:
    payload = SessionSendMessageRequest.model_validate(body)
    return await session_api.send_message(payload, object(), _USER, _WORKSPACE_ID, chat)  # type: ignore[arg-type]


# ---------- 发消息接口 ----------


@pytest.mark.parametrize(
    "body",
    [
        {"content": "你好", "team_definition_id": 5, "agent_id": 1},
        {"content": "你好", "team_definition_id": 5, "workflow_id": 8},
        {"session_id": 10, "content": "继续", "team_definition_id": 5, "agent_id": 1},
    ],
    ids=["with_agent", "with_workflow", "existing_session"],
)
async def test_send_rejects_team_together_with_agent_or_workflow(
    monkeypatch: pytest.MonkeyPatch, body: dict[str, Any]
) -> None:
    _install_session_lookup(monkeypatch, SimpleNamespace(id=10, agent_id=1, workflow_id=None))
    chat = _ChatRecorder()

    with pytest.raises(AgentException) as exc_info:
        await _send(body, chat)

    assert exc_info.value.message == "同一次请求不能同时指定Team和Agent或Workflow"
    assert exc_info.value.status_code == 400
    assert chat.calls == []


@pytest.mark.parametrize("session_team", [None, 6], ids=["plain_session", "other_team"])
async def test_send_rejects_switching_team_on_existing_session(
    monkeypatch: pytest.MonkeyPatch, session_team: int | None
) -> None:
    session = SimpleNamespace(
        id=10, agent_id=None, workflow_id=None, team_definition_id=session_team
    )
    _install_session_lookup(monkeypatch, session)
    chat = _ChatRecorder()

    with pytest.raises(AgentException) as exc_info:
        await _send({"session_id": 10, "content": "继续", "team_definition_id": 5}, chat)

    assert (exc_info.value.message, exc_info.value.status_code) == ("已有会话不能切换Team", 409)
    assert chat.calls == []


async def test_send_passes_team_through_and_skips_session_attribute_without_team(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 会话替身没有 team_definition_id：请求不带 Team 时不读它。
    _install_session_lookup(monkeypatch, SimpleNamespace(id=10, agent_id=None, workflow_id=None))
    chat = _ChatRecorder()

    await _send({"content": "开工", "team_definition_id": 5}, chat)
    await _send({"session_id": 10, "content": "继续"}, chat)

    assert [kwargs for _, kwargs in chat.calls] == [
        {"agent_id": None, "workflow_id": None, "team_definition_id": 5, "model_options": None},
        {"agent_id": None, "workflow_id": None, "team_definition_id": None, "model_options": None},
    ]


async def test_send_accepts_same_team_on_existing_team_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = SimpleNamespace(id=10, agent_id=None, workflow_id=None, team_definition_id=5)
    _install_session_lookup(monkeypatch, session)
    chat = _ChatRecorder()

    await _send({"session_id": 10, "content": "继续", "team_definition_id": 5}, chat)

    assert chat.calls[0][0] == (10, "继续")


# ---------- AgentService 分发 ----------


@dataclass
class _Runners:
    log: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = field(default_factory=list)

    def service(self) -> AgentService:
        runners = self

        class _Runner:
            def __init__(self, kind: str) -> None:
                self.kind = kind

            async def start(self, *args: Any, **kwargs: Any) -> ExecutionHandle:
                runners.log.append((self.kind, args, kwargs))
                return _HANDLE

        async def _cancel(session_id: int, turn_id: Any) -> Any:
            raise AssertionError("不应取消轮次")

        return AgentService(
            agent_runner=lambda: _Runner("agent"),  # type: ignore[arg-type,return-value]
            workflow_runner=lambda: _Runner("workflow"),  # type: ignore[arg-type,return-value]
            cancel_turn=_cancel,
        )


async def test_agent_service_dispatches_team_to_agent_runtime_only_when_given() -> None:
    runners = _Runners()
    service = runners.service()

    await service.chat(None, "开工", team_definition_id=5, model_options={"mode_slug": "standard"})
    await service.chat(10, "继续")

    assert runners.log == [
        (
            "agent",
            (None, "开工"),
            {"agent_id": None, "team_definition_id": 5, "model_options": {"mode_slug": "standard"}},
        ),
        ("agent", (10, "继续"), {"agent_id": None}),
    ]


@pytest.mark.parametrize("kwargs", [{"agent_id": 1}, {"workflow_id": 8}], ids=["agent", "workflow"])
async def test_agent_service_rejects_team_with_agent_or_workflow(kwargs: dict[str, Any]) -> None:
    runners = _Runners()

    with pytest.raises(ValueError, match="同一次请求不能同时指定Team和Agent或Workflow"):
        await runners.service().chat(None, "开工", team_definition_id=5, **kwargs)

    assert runners.log == []


# ---------- SessionService 准入 ----------


@dataclass
class _FakeSession:
    id: int = 10
    status: str = "idle"
    agent_id: int | None = None
    workflow_id: int | None = None
    team_definition_id: int | None = None
    auto_turns_since_user: int = 0


@dataclass
class _FakeSessionRepo:
    session: _FakeSession | None = None
    created: list[dict[str, Any]] = field(default_factory=list)

    async def get(self, session_id: int) -> _FakeSession | None:
        return self.session

    async def get_for_update(self, session_id: int) -> _FakeSession | None:
        return self.session

    async def update_status(self, session: _FakeSession, status: str) -> _FakeSession:
        session.status = status
        return session

    async def create(self, **fields: Any) -> _FakeSession:
        self.created.append(fields)
        self.session = _FakeSession(
            id=100,
            agent_id=fields["agent_id"],
            workflow_id=fields["workflow_id"],
            team_definition_id=fields["team_definition_id"],
        )
        return self.session


def _session_service(repo: _FakeSessionRepo) -> SessionService:
    service = SessionService.__new__(SessionService)
    service.db = object()
    service.repo = repo
    # 模型选项规则在下面单独覆盖。
    service.apply_model_options = AsyncMock()  # type: ignore[method-assign]
    return service


async def test_prepare_new_team_session_writes_team_definition_id() -> None:
    repo = _FakeSessionRepo()

    session = await _session_service(repo).prepare_for_message(
        None, "开工", 3, _WORKSPACE_ID, team_definition_id=5
    )

    assert repo.created[0]["team_definition_id"] == 5
    assert repo.created[0]["agent_id"] is None and repo.created[0]["workflow_id"] is None
    assert (session.team_definition_id, session.status) == (5, "running")


@pytest.mark.parametrize("kwargs", [{"agent_id": 1}, {"workflow_id": 8}], ids=["agent", "workflow"])
async def test_prepare_rejects_team_with_agent_or_workflow(kwargs: dict[str, Any]) -> None:
    repo = _FakeSessionRepo()

    with pytest.raises(AgentException) as exc_info:
        await _session_service(repo).prepare_for_message(
            None, "开工", 3, _WORKSPACE_ID, team_definition_id=5, **kwargs
        )

    assert exc_info.value.message == "同一次请求不能同时指定Team和Agent或Workflow"
    assert exc_info.value.status_code == 400
    assert repo.created == []


@pytest.mark.parametrize("session_team", [None, 6], ids=["plain_session", "other_team"])
async def test_prepare_rejects_switching_team_on_existing_session(session_team: int | None) -> None:
    repo = _FakeSessionRepo(_FakeSession(team_definition_id=session_team))

    with pytest.raises(AgentException) as exc_info:
        await _session_service(repo).prepare_for_message(
            10, "继续", 3, _WORKSPACE_ID, team_definition_id=5
        )

    assert (exc_info.value.message, exc_info.value.status_code) == ("已有会话不能切换Team", 409)
    assert repo.session is not None and repo.session.status == "idle"


async def test_prepare_existing_team_session_runs_without_rechecking_definition() -> None:
    repo = _FakeSessionRepo(_FakeSession(team_definition_id=5))
    service = _session_service(repo)

    first = await service.prepare_for_message(10, "继续", 3, _WORKSPACE_ID, team_definition_id=5)
    first.status = "idle"
    second = await service.prepare_for_message(10, "再继续", 3, _WORKSPACE_ID)

    assert first.status == second.status == "running"


@pytest.mark.parametrize(
    ("team_definition_id", "options"),
    [(5, {"mode_slug": "turbo"}), (5, {})],
    ids=["switch_to_turbo", "already_turbo"],
)
async def test_team_session_rejects_turbo_mode(
    team_definition_id: int, options: dict[str, Any]
) -> None:
    session = SimpleNamespace(
        workflow_id=None,
        team_definition_id=team_definition_id,
        mode_slug="turbo" if not options else "standard",
        thinking_effort="fast",
        model_provider_id=None,
        extra={},
    )
    # 校验发生在查模型供应商之前，数据库替身不会被用到。
    service = SessionService.__new__(SessionService)
    service.db = object()

    with pytest.raises(AgentException) as exc_info:
        await service.apply_model_options(session, 3, _WORKSPACE_ID, options)

    assert exc_info.value.message == "Team会话包含多智能体协作，请使用标准模式"
    assert exc_info.value.status_code == 400
    assert session.mode_slug == ("turbo" if not options else "standard")


# ---------- 主运行时准入：取名单 → 建会话 → 预建团队，同一事务 ----------


@dataclass
class _Log:
    calls: list[tuple[str, Any]] = field(default_factory=list)


class _Sessions:
    """会话存储替身：记下准入各步与 prepare_for_message 的入参。"""

    def __init__(self, log: _Log) -> None:
        self.log = log

    async def running_team_turn(self, session_id: int) -> None:
        return None

    async def prepare_for_message(
        self, session_id, content, user_id, workspace_id, agent_id, **kwargs
    ):
        self.log.calls.append(("prepare", (session_id, agent_id, kwargs)))
        return SimpleNamespace(id=session_id or 42)

    async def start_turn(self, session, user_id, workspace_id, content):
        self.log.calls.append(("start_turn", session.id))
        return SimpleNamespace(id=uuid4()), SimpleNamespace(id=1)

    async def claim_turn_lease(self, turn_id, owner, lease_seconds):
        self.log.calls.append(("claim", None))
        return 0


class _Db(RunSyncSession):
    def __init__(self, log: _Log) -> None:
        super().__init__()
        self.log = log

    async def commit(self) -> None:
        self.log.calls.append(("commit", None))


def _install_team_fakes(
    monkeypatch: pytest.MonkeyPatch, log: _Log, *, roster_error: AgentException | None = None
) -> SimpleNamespace:
    roster = SimpleNamespace(
        definition_id=5,
        name="周报小组",
        members=(SimpleNamespace(name="writer", role="写手", agent_id=1),),
    )

    class _Definitions:
        def __init__(self, db: Any) -> None:
            pass

        def require_launch_roster(self, definition_id: int, workspace_id: int) -> Any:
            log.calls.append(("roster", (definition_id, workspace_id)))
            if roster_error is not None:
                raise roster_error
            return roster

    class _Teams:
        def __init__(self, db: Any) -> None:
            pass

        async def seed_roster(self, session_id: int, **kwargs: Any) -> None:
            log.calls.append(("seed", (session_id, kwargs)))

    async def _launch(**kwargs: Any) -> Any:
        log.calls.append(("launch", None))
        return SimpleNamespace(turn_id=kwargs["turn_id"])

    monkeypatch.setattr(agent_module, "TeamDefinitionService", _Definitions)
    monkeypatch.setattr(agent_module, "TeamService", _Teams)
    monkeypatch.setattr(agent_module, "launch_turn_execution", _launch)
    return roster


def _start_runtime(log: _Log) -> AgentRuntime:
    """绕过组装根只测准入顺序：注入客户端，不解析回合配置；后台执行体被替换，不会运行。"""
    runtime = AgentRuntime.__new__(AgentRuntime)
    runtime.db = _Db(log)
    runtime.user_id = 3
    runtime.workspace_id = _WORKSPACE_ID
    runtime.llm = object()
    runtime.sessions = _Sessions(log)
    runtime._session_factory = object()
    runtime._rebuild = object()
    return runtime


async def test_start_new_team_session_seeds_roster_inside_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _Log()
    roster = _install_team_fakes(monkeypatch, log)

    await _start_runtime(log).start(None, "开工", team_definition_id=5)

    assert [op for op, _ in log.calls] == [
        "roster",
        "prepare",
        "seed",
        "start_turn",
        "claim",
        "commit",
        "launch",
    ]
    assert log.calls[0][1] == (5, _WORKSPACE_ID)
    assert log.calls[1][1] == (None, None, {"team_definition_id": 5})
    assert log.calls[2][1] == (
        42,
        {"team_name": "周报小组", "members": roster.members, "creator_id": "3"},
    )


async def test_start_existing_team_session_does_not_reseed(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _Log()
    _install_team_fakes(monkeypatch, log)

    await _start_runtime(log).start(10, "继续", team_definition_id=5)
    await _start_runtime(log).start(10, "再继续")

    prepares = [args for op, args in log.calls if op == "prepare"]
    assert prepares == [(10, None, {"team_definition_id": 5}), (10, None, {})]
    assert not any(op in {"roster", "seed"} for op, _ in log.calls)


async def test_start_stops_before_creating_session_when_roster_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _Log()
    error = AgentException.message(
        "Team成员「writer」不可用：Agent已停用", {"member": "writer"}, status_code=409
    )
    _install_team_fakes(monkeypatch, log, roster_error=error)

    with pytest.raises(AgentException) as exc_info:
        await _start_runtime(log).start(None, "开工", team_definition_id=5)

    assert exc_info.value is error
    assert [op for op, _ in log.calls] == ["roster"]
