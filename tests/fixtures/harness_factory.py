"""测试专用装配辅助：经组装根构造运行时，按需覆盖个别依赖。

运行时的构造参数全部必填，由组装根统一注入；测试不再直接 ``AgentRuntime(db, ...)``，
而是经这里的函数走 harness/bootstrap.py 的同一套工厂，只把要替换的依赖作为关键字覆盖传入。
``harness`` 参数可传入 ``dataclasses.replace(default_harness(), ...)`` 换掉整类实现。
不传时显式关掉作用域工具来源（``scoped_tools=()``），测试不碰网络和数据库；
需要作用域工具时传 ``replace(default_harness(), scoped_tools=(假来源,))``。
lead 唤醒与 lead 收件箱同样换成不做 I/O 的替身：回合完成后不会去唤醒 lead，每轮收件为空；
调度器提示口换成只记录的替身（不启动认领循环）。需要观察团队行为的测试自己传 ``lead_waker`` /
``lead_inbox`` / ``scheduler``。
"""

from dataclasses import replace
from typing import Any
from uuid import UUID

from core.wake import Wake
from harness.bootstrap import Harness, default_harness
from runtime.agent import AgentRuntime
from runtime.lead import LeadExecution, LeadRun, TurnFences
from runtime.subagent import SubAgentRunner
from runtime.teammate import TeammateRunner
from runtime.workflow import WorkflowRuntime
from tools.actions import ToolGateway


class NullLeadWaker:
    """不做 I/O 的 lead 唤醒：只记被唤醒的会话。"""

    def __init__(self) -> None:
        self.woken: list[int] = []

    async def wake_lead(self, session_id: int) -> None:
        self.woken.append(session_id)


class RecordingHints:
    """调度器提示口替身：只记下提交后交来的唤醒提示。"""

    def __init__(self) -> None:
        self.wakes: list[Wake] = []

    def hint(self, wake: Wake) -> None:
        self.wakes.append(wake)


class EmptyLeadInbox:
    """永远为空的 lead 收件箱。"""

    def __init__(self, db: Any = None) -> None:
        self.drained: list[int] = []

    async def drain(self, session_id: int) -> list[str]:
        self.drained.append(session_id)
        return []


class _NoDatabase:
    """测试默认装配的会话工厂：一打开就报错，没有显式接数据库的测试不会悄悄连上开发库。"""

    async def __aenter__(self) -> Any:
        raise AssertionError("测试默认装配没有数据库：需要时传自己的 session_factory 或工作单元网关")

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


def harness_for_tests(**overrides: Any) -> Harness:
    """测试默认装配：进程默认装配，但不带作用域工具来源，lead 唤醒、lead 收件箱与调度器提示口换成替身；
    会话工厂换成一打开就报错的替身（工作单元网关、后台执行的独立会话、模型查找都经它）。

    overrides 按字段替换（如接上测试自己的 session_factory）。
    """
    defaults: dict[str, Any] = {
        "scoped_tools": (),
        "scheduler": RecordingHints(),
        "lead_waker": lambda harness: NullLeadWaker(),
        "lead_inbox": EmptyLeadInbox,
        "session_factory": _NoDatabase,
    }
    return replace(default_harness(), **{**defaults, **overrides})


def make_agent_runtime(
    db: Any,
    *,
    user_id: int | None = None,
    workspace_id: int | None = None,
    harness: Harness | None = None,
    **overrides: Any,
) -> AgentRuntime:
    """经组装根装配主 Agent 运行时；overrides 可含 llm、reviewer、memory、sessions。"""
    return (harness or harness_for_tests()).agent_runtime(
        db, user_id=user_id, workspace_id=workspace_id, **overrides
    )


def make_subagent_runner(
    db: Any,
    *,
    bus: Any = None,
    harness: Harness | None = None,
    **overrides: Any,
) -> SubAgentRunner:
    """经组装根装配子代理运行器；overrides 可含 llm、reviewer、memory、sessions。"""
    return (harness or harness_for_tests()).subagent_runner(db, bus=bus, **overrides)


def make_teammate_runner(
    uow: Any,
    bus: Any,
    *,
    harness: Harness | None = None,
) -> TeammateRunner:
    """经组装根装配队友激活的执行体，工作单元由测试给出（记账网关或真实网关）。"""
    return (harness or harness_for_tests()).teammate_runner_on(uow, bus)


def make_workflow_runtime(
    db: Any,
    *,
    user_id: int | None = None,
    workspace_id: int | None = None,
    harness: Harness | None = None,
    **overrides: Any,
) -> WorkflowRuntime:
    """经组装根装配 Workflow 运行时；overrides 可含 llm、sessions。"""
    return (harness or harness_for_tests()).workflow_runtime(
        db, user_id=user_id, workspace_id=workspace_id, **overrides
    )


def platform_tools() -> Any:
    """组装根登记的进程级工具集，测试里替代原先直接调用的 builtin_tool_set()。"""
    return default_harness().tools


def install_runtime_classes(
    monkeypatch: Any,
    *,
    agent: Any = None,
    workflow: Any = None,
) -> None:
    """让组装根按请求装配出替身运行时：替身类按 ``cls(db, user_id=..., workspace_id=...)`` 构造。

    替换的是 Harness 的两个装配方法，get_agent_service 与 AgentService 的真实装配链路不变；
    构造替身时的参数形状与原先路由直接 new 运行时一致。
    """
    if agent is not None:

        def _agent_runtime(
            self: Harness, db: Any, *, user_id: int | None, workspace_id: int | None
        ) -> Any:
            return agent(db, user_id=user_id, workspace_id=workspace_id)

        monkeypatch.setattr(Harness, "agent_runtime", _agent_runtime)
    if workflow is not None:

        def _workflow_runtime(
            self: Harness, db: Any, *, user_id: int | None, workspace_id: int | None
        ) -> Any:
            return workflow(db, user_id=user_id, workspace_id=workspace_id)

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


def install_unit_of_work(monkeypatch: Any, factory: Any) -> None:
    """让组装根按执行构造的工作单元网关换成 factory(bus) 给出的替身（子代理运行器、lead 运行时都经它）。"""
    monkeypatch.setattr(Harness, "unit_of_work", lambda self, bus: factory(bus))


def loop_unit_of_work(
    *,
    current: list[dict[str, Any]] | None = None,
    message_id: int = 99,
    skills: str = "",
    plan: str | None = None,
) -> StubUnitOfWork:
    """只跑主循环的单测用的网关替身：本轮上下文、assistant 消息 ID、Skill 目录与计划按给定值交回。"""
    from session.service import TurnContext

    return StubUnitOfWork(
        {
            "load_turn_context": TurnContext([], list(current or []), 1, None),
            "append_turn_message": message_id,
            "begin_turn_round": (),
            "read_skill_catalog": skills,
            "read_active_plan": plan,
        }
    )


async def run_lead_loop(
    runtime: AgentRuntime,
    session: Any,
    turn: Any,
    additional_context: str | None = None,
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
    return await run_lead_turn(execution, session, turn, additional_context, budget)
