"""应用层入口 AgentService：把发消息、恢复人工交互、取消暂停点与取消轮次分发给对应的运行时。

运行时在 runtime 包里，依赖 session、tools 等 feature 域，应用层不导入它，只认这里声明的端口：
AgentRunner、WorkflowRunner 描述运行时要提供的能力，runtime 的 AgentRuntime、WorkflowRuntime 天然满足。
具体类由装配方以工厂形式注入，目前是 api/deps.py 的 get_agent_service，阶段 7 改由组装根装配。
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class ExecutionHandle:
    """返回给流式接口:从 start_cursor 之后开始跟随。

    input_id 非空表示这条发言注入了会话已有的活跃回合(排队中,在它的下一个轮次边界或后继回合入史),
    跟随方先告知排队、再订阅该回合;为空表示发言是新回合的起始消息。client_input_id 是请求带的客户端发言ID,
    跟随方回显在 input_queued、run_switched 上。
    follow 是跟随方式:start 从执行起点跟随;subscribe 按订阅语义(先发快照再跟随),用于人工交互决定的重放与
    提问被取消(返回现状);next_run 跟随人工交互决定之后接着执行的那次运行,挂起那次执行晚到的
    run_end(awaiting_interaction)在下一次运行开始之前不下发。
    """

    turn_id: UUID
    session_id: UUID
    start_cursor: str
    input_id: UUID | None = None
    client_input_id: str | None = None
    follow: Literal["start", "subscribe", "next_run"] = "start"


class CancelledSuspension(Protocol):
    """被取消的运行暂停点；interaction 域的 RuntimeSuspensionRecord 天然满足。"""

    @property
    def id(self) -> UUID: ...

    @property
    def session_id(self) -> UUID: ...

    @property
    def turn_id(self) -> UUID: ...

    @property
    def status(self) -> str: ...


class CancelledTurn(Protocol):
    """被取消轮次的终态；会话存储端口的 TurnTermination 天然满足。successor_turn_id 是收尾的同一事务建出的
    后继回合（有排队发言时），没建时为 None。"""

    @property
    def turn_id(self) -> UUID: ...

    @property
    def status(self) -> str: ...

    @property
    def session_status(self) -> str: ...

    @property
    def successor_turn_id(self) -> UUID | None: ...


class CancelledInteraction(Protocol):
    """取消运行暂停点的结果：被取消的暂停点与随之中断的轮次终态；runtime 的 CancelledInteraction 天然满足。"""

    @property
    def suspension(self) -> CancelledSuspension: ...

    @property
    def termination(self) -> CancelledTurn: ...


class AgentRunner(Protocol):
    """主 Agent 运行时：准入（发言入队后启动后台执行）、提交人工交互的决定（接着运行同一轮次）、
    取消运行暂停点。

    team_definition_id 只在新建 Team 会话或已有会话请求里带了 Team 时传入，否则不传；client_input_id 同样只在请求
    带了时传入。
    """

    async def start(
        self,
        db: AsyncSession,
        session_id: UUID | None,
        user_content: str,
        *,
        agent_id: UUID | None = None,
        team_definition_id: UUID | None = None,
        model_options: dict[str, Any] | None = None,
        client_input_id: str | None = None,
        artifact_ids: list[UUID] | None = None,
        application_context: dict[str, Any] | None = None,
    ) -> ExecutionHandle: ...

    async def start_resume(
        self,
        db: AsyncSession,
        session_id: UUID,
        request_id: UUID,
        kind: str,
        response_payload: dict[str, Any],
    ) -> ExecutionHandle: ...

    async def cancel_interaction(
        self,
        db: AsyncSession,
        session_id: UUID,
        suspension_id: UUID,
    ) -> CancelledInteraction: ...


class WorkflowRunner(Protocol):
    """Workflow 运行时：准入一次编排并启动后台执行。"""

    async def start(
        self,
        db: AsyncSession,
        session_id: UUID | None,
        user_content: str,
        *,
        workflow_id: UUID,
        model_options: dict[str, Any] | None = None,
        client_input_id: str | None = None,
        artifact_ids: list[UUID] | None = None,
    ) -> ExecutionHandle: ...


# 运行时绑定请求作用域的数据库会话，每次调用现建一个实例，所以注入的是工厂而不是实例。
type AgentRunnerFactory = Callable[[], AgentRunner]
type WorkflowRunnerFactory = Callable[[], WorkflowRunner]
type TurnCanceller = Callable[[AsyncSession, UUID, UUID], Awaitable[CancelledTurn]]


class AgentService:
    """对外的 Agent 入口：只做分发与运行时编排。

    鉴权、会话写权限与「已有会话不能切换 Agent / Workflow / Team」等会话级校验仍在 HTTP 层完成，
    这里收到的参数都已可信。
    """

    def __init__(
        self,
        *,
        agent_runner: AgentRunnerFactory,
        workflow_runner: WorkflowRunnerFactory,
        cancel_turn: TurnCanceller,
    ) -> None:
        self._agent_runner = agent_runner
        self._workflow_runner = workflow_runner
        self._cancel_turn = cancel_turn

    async def chat(
        self,
        db: AsyncSession,
        session_id: UUID | None,
        content: str,
        *,
        agent_id: UUID | None = None,
        workflow_id: UUID | None = None,
        team_definition_id: UUID | None = None,
        model_options: dict[str, Any] | None = None,
        client_input_id: str | None = None,
        artifact_ids: list[UUID] | None = None,
        application_context: dict[str, Any] | None = None,
    ) -> ExecutionHandle:
        """发一条用户消息：指定了 Workflow 走 Workflow 运行时，否则走主 Agent 运行时（含 Team 会话）。
        client_input_id（客户端发言ID）只在请求带了时传给运行时，没带时运行时入参与之前相同。"""
        if agent_id is not None and workflow_id is not None:
            raise ValueError("同一次请求不能同时指定Agent和Workflow")
        if team_definition_id is not None and (agent_id is not None or workflow_id is not None):
            raise ValueError("同一次请求不能同时指定Team和Agent或Workflow")
        if workflow_id is not None:
            # 没有模型选项时不传该参数，让运行时使用自己的默认值。
            workflow_kwargs: dict[str, Any] = {"workflow_id": workflow_id}
            if model_options:
                workflow_kwargs["model_options"] = model_options
            if client_input_id is not None:
                workflow_kwargs["client_input_id"] = client_input_id
            if artifact_ids:
                workflow_kwargs["artifact_ids"] = artifact_ids
            return await self._workflow_runner().start(db, session_id, content, **workflow_kwargs)

        agent_kwargs: dict[str, Any] = {"agent_id": agent_id}
        # 不带 Team 时不传该参数，普通会话的运行时入参保持原样。
        if team_definition_id is not None:
            agent_kwargs["team_definition_id"] = team_definition_id
        if model_options:
            agent_kwargs["model_options"] = model_options
        if client_input_id is not None:
            agent_kwargs["client_input_id"] = client_input_id
        if artifact_ids:
            agent_kwargs["artifact_ids"] = artifact_ids
        if application_context is not None:
            agent_kwargs["application_context"] = application_context
        return await self._agent_runner().start(db, session_id, content, **agent_kwargs)

    async def resume(
        self,
        db: AsyncSession,
        session_id: UUID,
        request_id: UUID,
        kind: str,
        response_payload: dict[str, Any],
    ) -> ExecutionHandle:
        """提交人工交互的决定并跟随原轮次；只有主 Agent 会挂起等待人工交互。"""
        return await self._agent_runner().start_resume(
            db,
            session_id,
            request_id,
            kind,
            response_payload,
        )

    async def cancel_interaction(
        self,
        db: AsyncSession,
        session_id: UUID,
        suspension_id: UUID,
    ) -> CancelledInteraction:
        """取消运行暂停点，关联的轮次随之中断。"""
        return await self._agent_runner().cancel_interaction(db, session_id, suspension_id)

    async def cancel_turn(
        self, db: AsyncSession, session_id: UUID, turn_id: UUID
    ) -> CancelledTurn:
        """停止按钮：停止任何未终结的轮次（待认领、执行中、执行中断待续跑、等人）。"""
        return await self._cancel_turn(db, session_id, turn_id)
