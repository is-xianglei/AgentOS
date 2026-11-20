"""Team 会话的准入：发消息接口的三方互斥与不能切换、Session 准入写列、拒绝极速模式、
AgentService 分发，以及主运行时在准入事务里取名单、建会话、预建运行时团队的顺序。

数据库与协作 Service 全部打桩；预建团队与整体回滚的真实行为见 tests/test_team_seed_pg.py。
"""

from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock
from uuid import uuid4

import pytest

from core.errors import AgentException
from core.wake import WakeHint
from harness.app.agent_service import AgentService, ExecutionHandle
from runtime.scripts import admission as admission_module
from runtime.agent import AgentRuntime
from session import api as session_api
from session.schemas import SessionSendMessageRequest
from session.service import MessagePreview, ModelOptionsView, SessionService
from tests.fixtures.request_uow import ScriptGateway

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
    def require_write_access(self: Any, session_id: int, user_id: int, workspace_id: int):
        return session

    monkeypatch.setattr(SessionService, "require_write_access", require_write_access)
    # SSE 跟随与本测试无关，直接返回执行句柄。
    monkeypatch.setattr(session_api, "follow_execution", lambda handle, read: handle)
    monkeypatch.setattr(session_api, "sse_response", lambda handle: handle)


async def _send(body: dict[str, Any], chat: _ChatRecorder) -> Any:
    payload = SessionSendMessageRequest.model_validate(body)
    uow: Any = ScriptGateway()
    user: Any = _USER
    agent_service: Any = chat
    return await session_api.send_message(payload, uow, user, _WORKSPACE_ID, agent_service)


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
        {
            "agent_id": None,
            "workflow_id": None,
            "team_definition_id": 5,
            "model_options": None,
            "client_input_id": None,
        },
        {
            "agent_id": None,
            "workflow_id": None,
            "team_definition_id": None,
            "model_options": None,
            "client_input_id": None,
        },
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
    lifecycle: str = "active"
    user_id: int = 3
    workspace_id: int = _WORKSPACE_ID
    agent_id: int | None = None
    workflow_id: int | None = None
    team_definition_id: int | None = None


@dataclass
class _FakeSessionRepo:
    session: _FakeSession | None = None
    created: list[dict[str, Any]] = field(default_factory=list)

    def get(self, session_id: int) -> _FakeSession | None:
        return self.session

    def get_for_update(self, session_id: int) -> _FakeSession | None:
        return self.session

    def create(self, **fields: Any) -> _FakeSession:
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
    service.apply_model_options = Mock()  # type: ignore[method-assign]
    return service


def _session_for_message(
    service: SessionService, session_id: int | None, content: str, **kwargs: Any
) -> Any:
    """准入的取会话与校验一步（入队握手之前）：不加会话行锁、不改状态。"""
    return service._session_for_message(
        session_id,
        content,
        3,
        _WORKSPACE_ID,
        kwargs.get("agent_id"),
        kwargs.get("workflow_id"),
        kwargs.get("team_definition_id"),
    )


async def test_prepare_new_team_session_writes_team_definition_id() -> None:
    repo = _FakeSessionRepo()

    session = _session_for_message(_session_service(repo), None, "开工", team_definition_id=5)

    assert repo.created[0]["team_definition_id"] == 5
    assert repo.created[0]["agent_id"] is None and repo.created[0]["workflow_id"] is None
    # 会话的运行态由入队握手建出的回合派生，取会话这一步不写会话。
    assert (session.team_definition_id, session.lifecycle) == (5, "active")


@pytest.mark.parametrize("kwargs", [{"agent_id": 1}, {"workflow_id": 8}], ids=["agent", "workflow"])
async def test_prepare_rejects_team_with_agent_or_workflow(kwargs: dict[str, Any]) -> None:
    repo = _FakeSessionRepo()

    with pytest.raises(AgentException) as exc_info:
        _session_for_message(
            _session_service(repo), None, "开工", team_definition_id=5, **kwargs
        )

    assert exc_info.value.message == "同一次请求不能同时指定Team和Agent或Workflow"
    assert exc_info.value.status_code == 400
    assert repo.created == []


@pytest.mark.parametrize("session_team", [None, 6], ids=["plain_session", "other_team"])
async def test_prepare_rejects_switching_team_on_existing_session(session_team: int | None) -> None:
    repo = _FakeSessionRepo(_FakeSession(team_definition_id=session_team))

    with pytest.raises(AgentException) as exc_info:
        _session_for_message(_session_service(repo), 10, "继续", team_definition_id=5)

    assert (exc_info.value.message, exc_info.value.status_code) == ("已有会话不能切换Team", 409)
    assert repo.session is not None and repo.session.lifecycle == "active"


async def test_prepare_existing_team_session_runs_without_rechecking_definition() -> None:
    """已有 Team 会话带同一个 Team 或不带都放行；执行中同样放行（取会话不看运行态），发言注入活跃回合（P1）。"""
    repo = _FakeSessionRepo(_FakeSession(team_definition_id=5))
    service = _session_service(repo)

    first = _session_for_message(service, 10, "继续", team_definition_id=5)
    second = _session_for_message(service, 10, "再继续")

    assert first is second is repo.session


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
        service.apply_model_options(session, 3, _WORKSPACE_ID, options)

    assert exc_info.value.message == "Team会话包含多智能体协作，请使用标准模式"
    assert exc_info.value.status_code == 400
    assert session.mode_slug == ("turbo" if not options else "standard")


# ---------- 主运行时准入：取名单 → 建会话 → 预建团队，同一事务 ----------


@dataclass
class _Log:
    calls: list[tuple[str, Any]] = field(default_factory=list)


class _Requests:
    """请求网关替身：在替身会话上执行真实的准入脚本（open_session、preview_message、admit_message），
    提交时记一笔，写脚本交回的唤醒提示在提交之后记一笔（交给调度器）。"""

    def __init__(self, log: _Log) -> None:
        self.log = log

    async def read(self, script: Any, /, *args: Any) -> Any:
        return script(object(), *args)

    async def write(self, fence: Any, script: Any, /, *args: Any) -> Any:
        assert fence is None
        outcome = script(object(), *args)
        self.log.calls.append(("uow.commit", script.__name__))
        for wake in outcome.wake:
            self.log.calls.append(("hint", wake.kind))
        return outcome.value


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

        def seed_roster(self, session_id: int, **kwargs: Any) -> None:
            log.calls.append(("seed", (session_id, kwargs)))

    class _NewSessions:
        """会话服务替身：建会话、准入前的读与入队各记一笔。"""

        def __init__(self, db: Any) -> None:
            pass

        def open_for_message(self, content: str, user_id: int, workspace_id: int, **kwargs: Any):
            log.calls.append(("open", (content, kwargs)))
            return SimpleNamespace(id=42)

        def preview_message(self, session_id: int, *args: Any) -> Any:
            log.calls.append(("mode", session_id))
            view = SimpleNamespace(id=session_id, mode_slug="standard")
            return MessagePreview(
                session=view,  # type: ignore[arg-type]
                options=ModelOptionsView(_WORKSPACE_ID, 3, "standard", "fast", None, {}),
            )

        def admit_message(
            self, session_id, content, user_id, workspace_id, agent_id, workflow_id,
            model_options, team_definition_id, additional_context,
            *, client_input_id=None, new_session=False,
        ) -> Any:
            kwargs = {}
            if team_definition_id is not None:
                kwargs["team_definition_id"] = team_definition_id
            log.calls.append(("prepare", (session_id, agent_id, kwargs)))
            turn_id = uuid4()
            return SimpleNamespace(
                session=SimpleNamespace(id=session_id),
                turn_id=turn_id,
                start_offset=0,
                input_id=None,
                wake=(WakeHint("turn", turn_id),),
            )

    monkeypatch.setattr(admission_module, "TeamDefinitionService", _Definitions)
    monkeypatch.setattr(admission_module, "TeamService", _Teams)
    monkeypatch.setattr(admission_module, "SessionService", _NewSessions)
    return roster


def _start_runtime(log: _Log) -> AgentRuntime:
    """绕过组装根只测准入顺序：注入客户端，不解析回合配置；准入的每一步经请求网关替身执行真实脚本。"""
    runtime = AgentRuntime.__new__(AgentRuntime)
    runtime.user_id = 3
    runtime.workspace_id = _WORKSPACE_ID
    runtime.llm = object()
    runtime.bus = object()
    runtime.uow = None
    runtime.requests = _Requests(log)
    return runtime


async def test_start_new_team_session_seeds_roster_with_session_before_hook(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _Log()
    roster = _install_team_fakes(monkeypatch, log)

    await _start_runtime(log).start(None, "开工", team_definition_id=5)

    # 新会话先由一个写脚本取名单、建会话、预建团队并提交；之后才读目标会话、执行 UserPromptSubmit、入队写。
    assert [op for op, _ in log.calls] == [
        *("roster", "open", "seed", "uow.commit"),
        *("mode", "prepare", "uow.commit", "hint"),
    ]
    assert log.calls[0][1] == (5, _WORKSPACE_ID)
    assert log.calls[1][1] == ("开工", {"agent_id": None, "team_definition_id": 5})
    assert log.calls[2][1] == (
        42,
        {"team_name": "周报小组", "members": roster.members, "creator_id": "3"},
    )
    assert log.calls[4][1] == 42
    assert log.calls[5][1] == (42, None, {"team_definition_id": 5})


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
