"""测试专用装配辅助：经组装根构造运行时，按需覆盖个别依赖。

运行时的构造参数全部必填，由组装根统一注入；测试不直接 ``AgentRuntime(...)``，而是经这里的函数走
harness/bootstrap.py 的同一套工厂，只把要替换的依赖作为关键字覆盖传入。运行时不持有数据库会话：请求路径的读写
经第一个参数给的请求网关（不给时用装配的 request_uow()，测试默认装配下一打开会话就报错）。
``harness`` 参数可传入 ``dataclasses.replace(default_harness(), ...)`` 换掉整类实现。
不传时显式关掉作用域工具来源（``scoped_tools=()``），测试不碰网络和数据库；
需要作用域工具时传 ``replace(default_harness(), scoped_tools=(假来源,))``。
调度器提示口换成只记录的替身（不启动认领循环）；需要观察调度的测试自己传 ``scheduler``。
会话沙箱用内存替身驱动（tests/fixtures/fake_sandbox_driver.py），不碰本机与集群；需要观察时传自己的 ``sandbox_driver``。
"""

from dataclasses import replace
from typing import Any
from uuid import UUID

from core.event_bus import NullStreamBus
from core.wake import WakeHint
from harness.app.uow_port import RunFence
from harness.bootstrap import Harness, default_harness
from harness.domain.tool import ToolCaller, ToolCallKey
from runtime.agent import AgentRuntime
from runtime.lead import LeadExecution, LeadRun, TurnFences
from runtime.subagent import SubAgentRunner
from runtime.teammate import TeammateRunner
from runtime.workflow import WorkflowRuntime
from tests.fixtures.fake_sandbox_driver import FakeSandboxDriver, fake_sandbox_config
from tools.actions import ToolGateway


class RecordingHints:
    """调度器提示口替身：只记下提交后交来的唤醒提示。"""

    def __init__(self) -> None:
        self.wakes: list[WakeHint] = []

    def hint(self, wake: WakeHint) -> None:
        self.wakes.append(wake)


class _NoDatabase:
    """测试默认装配的会话工厂：一打开就报错，没有显式接数据库的测试不会悄悄连上测试库。"""

    async def __aenter__(self) -> Any:
        raise AssertionError("测试默认装配没有数据库：需要时传自己的 session_factory 或工作单元网关")

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


def harness_for_tests(**overrides: Any) -> Harness:
    """测试默认装配：进程默认装配，但不带作用域工具来源，调度器提示口换成只记录的替身；
    会话工厂换成一打开就报错的替身（三种工作单元网关、租约存储与模型解析器的读都经它）。

    overrides 按字段替换（如接上测试自己的 session_factory）。
    """
    driver = FakeSandboxDriver()
    defaults: dict[str, Any] = {
        "scoped_tools": (),
        "scheduler": RecordingHints(),
        "session_factory": _NoDatabase,
        "sandbox_driver": lambda: driver,
        "sandbox_config": fake_sandbox_config,
    }
    return replace(default_harness(), **{**defaults, **overrides})


def make_agent_runtime(
    requests: Any = None,
    *,
    user_id: int | None = None,
    workspace_id: int | None = None,
    harness: Harness | None = None,
    **overrides: Any,
) -> AgentRuntime:
    """经组装根装配主 Agent 运行时；requests 是请求网关（替身或真实网关），overrides 可含 llm、reviewer、memory。"""
    built = harness or harness_for_tests()
    if requests is None:
        requests = built.request_uow()
    return built.agent_runtime(requests, user_id=user_id, workspace_id=workspace_id, **overrides)


def make_subagent_runner(
    *,
    bus: Any = None,
    harness: Harness | None = None,
    **overrides: Any,
) -> SubAgentRunner:
    """经组装根装配子代理运行器（不开数据库会话）；overrides 可含 llm、reviewer、memory。

    bus 是父执行的事件出口，不给时用丢弃全部事件的空总线。
    """
    if bus is None:
        bus = NullStreamBus()
    return (harness or harness_for_tests()).subagent_runner(bus=bus, **overrides)


def root_fence(turn_id: UUID, owner: str = "owner-test") -> RunFence:
    """子运行沿用的根运行检查点围栏（lead / Workflow 回合）。"""
    return RunFence("turn", turn_id, owner, allow=frozenset({"running"}))


def agent_call(turn_id: UUID, tool_use_id: str = "agent-call") -> ToolCallKey:
    """lead 回合里一次 Agent 工具调用的账本键：子运行指回它。"""
    return ToolCaller.lead(turn_id).key(tool_use_id)


def make_teammate_runner(
    uow: Any,
    bus: Any,
    *,
    harness: Harness | None = None,
) -> TeammateRunner:
    """经组装根装配队友激活的执行体，工作单元由测试给出（记账网关或真实网关）。"""
    return (harness or harness_for_tests()).teammate_runner_on(uow, bus)


def make_workflow_runtime(
    requests: Any = None,
    *,
    user_id: int | None = None,
    workspace_id: int | None = None,
    harness: Harness | None = None,
    **overrides: Any,
) -> WorkflowRuntime:
    """经组装根装配 Workflow 运行时；requests 同 make_agent_runtime，overrides 可含 llm。"""
    built = harness or harness_for_tests()
    if requests is None:
        requests = built.request_uow()
    return built.workflow_runtime(requests, user_id=user_id, workspace_id=workspace_id, **overrides)


def platform_tools() -> Any:
    """组装根登记的进程级工具集，测试里替代原先直接调用的 builtin_tool_set()。"""
    return default_harness().tools


def install_runtime_classes(
    monkeypatch: Any,
    *,
    agent: Any = None,
    workflow: Any = None,
) -> None:
    """让组装根按请求装配出替身运行时：替身类按 ``cls(requests, user_id=..., workspace_id=...)`` 构造。

    替换的是 Harness 的两个装配方法，get_agent_service 与 AgentService 的真实装配链路不变；
    构造替身时的参数形状与组装根一致（第一个参数是请求网关）。
    """
    if agent is not None:

        def _agent_runtime(
            self: Harness, requests: Any, *, user_id: int | None, workspace_id: int | None
        ) -> Any:
            return agent(requests, user_id=user_id, workspace_id=workspace_id)

        monkeypatch.setattr(Harness, "agent_runtime", _agent_runtime)
    if workflow is not None:

        def _workflow_runtime(
            self: Harness, requests: Any, *, user_id: int | None, workspace_id: int | None
        ) -> Any:
            return workflow(requests, user_id=user_id, workspace_id=workspace_id)

        monkeypatch.setattr(Harness, "workflow_runtime", _workflow_runtime)


def make_lead_execution(
    runtime: AgentRuntime,
    *,
    uow: Any,
    bus: Any,
    session_id: int,
    turn_id: UUID,
    owner: str = "owner-test",
) -> LeadExecution:
    """在给定的工作单元网关（记账网关或替身）上装配 lead 执行体，走运行时的同一套装配方法。

    运行时绑定到这次执行（事件出口、租约持有者、网关）；回合配置里的真实工具网关改绑本执行的 RunCalls，
    测试替换成替身的网关原样保留。用于直接驱动执行体的某一段（工具批次、主循环）的单测与黄金测试。
    """
    runtime.bus = bus
    runtime.lease_owner = owner
    runtime.uow = uow
    run = LeadRun(
        session_id=session_id,
        turn_id=turn_id,
        owner=owner,
        user_id=runtime.user_id or 0,
        workspace_id=runtime.workspace_id or 0,
    )
    fences = TurnFences(run)
    configuration = runtime.configuration
    calls = runtime.turn_calls(fences, configuration.agent_id, configuration.policies)
    if isinstance(configuration.gateway, ToolGateway):
        runtime.configuration = replace(
            configuration, gateway=replace(configuration.gateway, binding=calls)
        )
    return runtime.lead_execution(fences, calls)


class StubUnitOfWork:
    """不执行脚本的工作单元网关替身：记下每次读写的脚本名与实参，按脚本名返回预设值（缺省 None）。

    用于只关心执行体控制流的单测；要执行真实脚本用 tests/fixtures/recording_uow.py 或 run_sync_session.ScriptUnitOfWork。
    """

    def __init__(self, values: dict[str, Any] | None = None) -> None:
        self.values = dict(values or {})
        self.calls: list[tuple[str, str, tuple[Any, ...]]] = []

    async def write(self, fence: Any, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        name = getattr(script, "__name__", repr(script))
        self.calls.append(("write", name, args))
        return self.values.get(name)

    async def read(self, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        name = getattr(script, "__name__", repr(script))
        self.calls.append(("read", name, args))
        return self.values.get(name)


def bind_test_execution(
    runtime: AgentRuntime, uow: Any, bus: Any, owner: str = "owner-test"
) -> None:
    """把运行时绑定到一次测试执行：事件出口、租约持有者与给定的工作单元网关（不经组装根构造网关）。"""
    runtime.bus = bus
    runtime.lease_owner = owner
    runtime.uow = uow


class RequestPathBus:
    """请求路径网关替身用的事件出口：请求路径没有事件流的写入权，脚本交回事件即断言失败（与真实网关报错同义）。"""

    async def emit(self, event: Any) -> None:
        raise AssertionError(f"请求路径的写脚本不得交回事件：{event!r}")

    def mark_lease_lost(self) -> None:
        raise AssertionError("请求路径的写不带围栏，不会失租")

    @property
    def folded_offset(self) -> int | None:
        return None

    async def reserve(self) -> int | None:
        raise AssertionError("请求路径的写不预留事件 offset")

    async def release(self, offset: int | None) -> None:
        raise AssertionError("请求路径的写不预留事件 offset")


def install_unit_of_work(monkeypatch: Any, factory: Any) -> None:
    """让组装根构造的工作单元网关换成 factory(bus) 给出的替身：按执行构造的（子代理运行器、lead 运行时）
    用执行的事件出口，请求路径的（建会话、人工交互的决定与取消）用 RequestPathBus。"""
    monkeypatch.setattr(Harness, "unit_of_work", lambda self, bus: factory(bus))
    monkeypatch.setattr(Harness, "request_uow", lambda self: factory(RequestPathBus()))


def loop_unit_of_work(
    *,
    current: list[dict[str, Any]] | None = None,
    message_id: int = 99,
    skills: str = "",
    plan: str | None = None,
) -> StubUnitOfWork:
    """只跑主循环的单测用的网关替身：本轮上下文、assistant 消息 ID、Skill 目录与计划按给定值交回。"""
    from session.service import RoundInputs, TurnContext

    return StubUnitOfWork(
        {
            "load_turn_context": TurnContext([], list(current or []), 1, None),
            "append_turn_message": message_id,
            "begin_turn_round": RoundInputs(user_inputs=0, team_mails=0),
            "read_skill_catalog": skills,
            "read_active_plan": plan,
        }
    )


async def run_lead_loop(
    runtime: AgentRuntime,
    session: Any,
    turn: Any,
    *,
    uow: Any,
    bus: Any = None,
    memory: Any = None,
    stop_hooks: Any = None,
    budget: Any = None,
) -> Any:
    """在给定网关上装配 lead 执行体，跑一个回合的主循环（不含开场与终态），返回 TurnLoopResult。

    memory、stop_hooks 是执行体上记忆 Provider 与 Stop hook 的覆盖项；不给时用运行时装配的。
    """
    from runtime.lead_loop import run_lead_turn

    execution = make_lead_execution(
        runtime,
        uow=uow,
        bus=bus if bus is not None else runtime.bus,
        session_id=session.id,
        turn_id=turn.id,
    )
    if memory is not None:
        execution.memory = memory
    if stop_hooks is not None:
        execution.stop_hooks = stop_hooks  # type: ignore[method-assign]
    return await run_lead_turn(execution, session, turn, budget)
