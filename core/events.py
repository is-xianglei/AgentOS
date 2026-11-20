"""流式事件的类型化定义(对齐 docs/streaming-protocol.md)。

统一 orchestrator(主循环)、subagent(一次性子代理)、teammate(持久成员)三类
产出者的事件构造。所有事件封装为对象,不裸传 dict,通过 to_dict() 序列化为 SSE 帧;
sequence 由 StreamBus 在入队时注入,不在对象构造期填充。

三类信封:
1. StreamEvent —— actor 产出的生命周期、内容、工具、交互、错误和编排进度事件。
2. RuntimeEvent —— 会话级控制事件(如 session_ready),不属于某个 actor 的产出,
   仅用于前端建立连接 / 拿 session 元信息。
3. RunEvent —— 一次执行的边界事件(run_started / run_end),由执行包装层写入,
   业务代码不直接构造。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ActorRole(str, Enum):
    """事件产出者的绝对种类(不随团队层级变化)。"""

    ORCHESTRATOR = "orchestrator"  # 会话主循环
    SUBAGENT = "subagent"  # Agent 工具派的一次性子代理
    TEAMMATE = "teammate"  # TeamSpawn 派的持久成员


class EventType(str, Enum):
    """协议事件类型。除 workflow_progress 仅由 Workflow 编排者(orchestrator)产出外,
    其余所有 actor 通用。
    """

    TURN_START = "turn_start"
    TURN_END = "turn_end"
    BLOCK_START = "block_start"
    BLOCK_STOP = "block_stop"
    THINKING_DELTA = "thinking_delta"
    TEXT_DELTA = "text_delta"
    TOOL_USE = "tool_use"
    TOOL_RESULT = "tool_result"
    INTERACTION_REQUEST = "interaction_request"
    ERROR = "error"
    WORKFLOW_PROGRESS = "workflow_progress"


class BlockType(str, Enum):
    """内容块类型。"""

    THINKING = "thinking"
    TEXT = "text"
    TOOL_USE = "tool_use"


@dataclass(frozen=True)
class TeamRef:
    """团队引用(仅 teammate 的 actor 携带)。is_lead 表达团队内相对角色。"""

    id: int
    is_lead: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "is_lead": self.is_lead}


@dataclass(frozen=True)
class Actor:
    """事件产出者。

    role 是绝对种类;name 是显示名(orchestrator 固定 'orchestrator',
    subagent 用 agent_type,teammate 用成员名)。run_id 用于区分同名并发运行
    (subagent 的唯一键);task/team 是只在开场事件携带的元信息。
    agent_id 供前端把事件稳定归到工作流图节点:name 可能重名或被截断,主键不会。
    """

    role: ActorRole
    name: str
    run_id: str | None = None
    task: str | None = None
    team: TeamRef | None = None
    # 数据库 Agent 主键;仅 workflow 成员携带,内置子代理 / teammate / 主循环为 None。
    agent_id: int | None = None

    def to_dict_full(self) -> dict[str, Any]:
        """完整形态:供开场事件(turn_start)使用,带 task / team。"""
        data: dict[str, Any] = {"role": self.role.value, "name": self.name}
        if self.run_id is not None:
            data["run_id"] = self.run_id
        if self.task is not None:
            data["task"] = self.task
        if self.team is not None:
            data["team"] = self.team.to_dict()
        if self.agent_id is not None:
            data["agent_id"] = self.agent_id
        return data

    def to_dict_compact(self) -> dict[str, Any]:
        """精简形态:供高频增量事件使用,只带定位键。

        agent_id 也在此输出:前端靠增量事件归节点,只在 turn_start 带等于没加。
        """
        data: dict[str, Any] = {"role": self.role.value, "name": self.name}
        if self.run_id is not None:
            data["run_id"] = self.run_id
        if self.agent_id is not None:
            data["agent_id"] = self.agent_id
        return data


# 主循环来源常量,避免到处手写。
ORCHESTRATOR_ACTOR = Actor(role=ActorRole.ORCHESTRATOR, name="orchestrator")


def subagent_run_key(run_id: int) -> str:
    """一次子运行（subagent_runs.id）在事件里的 actor.run_id；续跑时 run_resumed 按它给出各子运行的落库水位。"""
    return f"run-{run_id}"


def subagent_actor(
    agent_type: str,
    run_id: str,
    task: str | None = None,
    *,
    agent_id: int | None = None,
) -> Actor:
    """构造一次性子代理来源(唯一键是 run_id);agent_id 仅 workflow 成员传入。"""
    return Actor(
        role=ActorRole.SUBAGENT,
        name=agent_type,
        run_id=run_id,
        task=task,
        agent_id=agent_id,
    )


def teammate_actor(
    name: str,
    run_id: str,
    task: str | None = None,
    team: TeamRef | None = None,
) -> Actor:
    """构造持久成员来源(唯一键是 name)。"""
    return Actor(role=ActorRole.TEAMMATE, name=name, run_id=run_id, task=task, team=team)


@dataclass(frozen=True)
class BlockInfo:
    """内容块信息(block_start 带 block_type,block_stop 只需 index)。"""

    index: int
    block_type: BlockType | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"index": self.index}
        if self.block_type is not None:
            data["block_type"] = self.block_type.value
        return data


@dataclass(frozen=True)
class ToolInfo:
    """工具调用 / 结果信息。

    tool_use 用 id/name/input;tool_result 用 id/name/output/is_error。
    用同一个对象承载,序列化时按非 None 字段输出。source 是工具来源(MCP 工具为
    "mcp:{server_key}"),内置工具为 None 不输出,现有事件逐字节不变。
    """

    id: str
    name: str
    input: dict[str, Any] | None = None
    output: str | None = None
    is_error: bool | None = None
    source: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"id": self.id, "name": self.name}
        if self.input is not None:
            data["input"] = self.input
        if self.output is not None:
            data["output"] = self.output
        if self.is_error is not None:
            data["is_error"] = self.is_error
        if self.source is not None:
            data["source"] = self.source
        return data


@dataclass(frozen=True)
class InteractionInfo:
    """需要客户端响应的通用人工交互请求。"""

    request_id: str
    suspension_id: str
    kind: str
    request_payload: dict[str, Any] = field(default_factory=dict)
    schema_version: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "suspension_id": self.suspension_id,
            "kind": self.kind,
            "schema_version": self.schema_version,
            "request_payload": self.request_payload,
        }


@dataclass(frozen=True)
class Usage:
    """token 用量(turn_end 携带)。

    cache_creation/cache_read 为缓存写入/命中的 input token 数,用于成本核算
    (缓存读取计费远低于新鲜 input)。缺省 0 兼容不返回缓存字段的场景。
    """

    input_tokens: int = 0
    output_tokens: int = 0
    cache_creation_input_tokens: int = 0
    cache_read_input_tokens: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_creation_input_tokens": self.cache_creation_input_tokens,
            "cache_read_input_tokens": self.cache_read_input_tokens,
        }


@dataclass(frozen=True)
class ErrorInfo:
    """归一化错误信息。retriable=可重试,fatal=该条流是否终止。"""

    code: str
    message: str
    retriable: bool = False
    fatal: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "retriable": self.retriable,
            "fatal": self.fatal,
        }


class WorkflowPhase(str, Enum):
    """编排进度所处阶段。member 是成员节点,其余是编排者自身的阶段。"""

    MEMBER = "member"
    ROUTING = "routing"
    MERGING = "merging"


class WorkflowProgressStatus(str, Enum):
    """进度节点状态:running 已开始,done 正常完成,failed 异常终止(不含取消)。"""

    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"


@dataclass(frozen=True)
class WorkflowProgressInfo:
    """Workflow 编排进度:phase/status 受控,其余按非 None 输出。

    member 阶段必带 agent_id;member_name 通常同时携带,但配置期失败(成员停用/软删/不存在)
    时拿不到 Agent 名,允许为 None。routing/done 带被选中的 agent_id;
    ordinal/total 仅 Sequential 的 member 阶段携带(1 起算)。不带成员输出正文与路由理由。
    """

    phase: WorkflowPhase
    status: WorkflowProgressStatus
    agent_id: int | None = None
    member_name: str | None = None
    ordinal: int | None = None
    total: int | None = None

    def __post_init__(self) -> None:
        """构造期拦下非法字段组合,让契约在类型层而非前端状态机里暴露。"""
        if self.phase is WorkflowPhase.MEMBER:
            # 只强制 agent_id:前端靠它归节点;member_name 在配置期失败时无从获取,不作强制。
            if self.agent_id is None:
                raise ValueError("member 阶段的进度事件必须携带 agent_id")
        elif self.ordinal is not None or self.total is not None:
            raise ValueError(f"{self.phase.value} 阶段的进度事件不得携带 ordinal / total")

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"phase": self.phase.value, "status": self.status.value}
        if self.agent_id is not None:
            data["agent_id"] = self.agent_id
        if self.member_name is not None:
            data["member_name"] = self.member_name
        if self.ordinal is not None:
            data["ordinal"] = self.ordinal
        if self.total is not None:
            data["total"] = self.total
        return data


@dataclass
class StreamEvent:
    """Actor 级流式协议事件的统一载体。

    type 决定携带哪些 payload 子对象;sequence 由 StreamBus 注入。
    用工厂方法构造,不直接填字段,保证各类型字段组合正确。
    """

    type: EventType
    actor: Actor
    session_id: int
    block: BlockInfo | None = None
    tool: ToolInfo | None = None
    interaction: InteractionInfo | None = None
    usage: Usage | None = None
    error: ErrorInfo | None = None
    text: str | None = None
    stop_reason: str | None = None
    progress: WorkflowProgressInfo | None = None
    sequence: int | None = None

    # ---- 工厂方法:生命周期 ----

    @classmethod
    def turn_start(cls, actor: Actor, session_id: int) -> StreamEvent:
        return cls(type=EventType.TURN_START, actor=actor, session_id=session_id)

    @classmethod
    def turn_end(
        cls, actor: Actor, session_id: int, stop_reason: str | None, usage: Usage | None
    ) -> StreamEvent:
        return cls(
            type=EventType.TURN_END,
            actor=actor,
            session_id=session_id,
            stop_reason=stop_reason,
            usage=usage,
        )

    # ---- 工厂方法:内容块 ----

    @classmethod
    def block_start(
        cls, actor: Actor, session_id: int, index: int, block_type: BlockType
    ) -> StreamEvent:
        return cls(
            type=EventType.BLOCK_START,
            actor=actor,
            session_id=session_id,
            block=BlockInfo(index=index, block_type=block_type),
        )

    @classmethod
    def block_stop(cls, actor: Actor, session_id: int, index: int) -> StreamEvent:
        return cls(
            type=EventType.BLOCK_STOP,
            actor=actor,
            session_id=session_id,
            block=BlockInfo(index=index),
        )

    # ---- 工厂方法:内容增量 ----

    @classmethod
    def thinking_delta(cls, actor: Actor, session_id: int, index: int, text: str) -> StreamEvent:
        return cls(
            type=EventType.THINKING_DELTA,
            actor=actor,
            session_id=session_id,
            block=BlockInfo(index=index),
            text=text,
        )

    @classmethod
    def text_delta(cls, actor: Actor, session_id: int, index: int, text: str) -> StreamEvent:
        return cls(
            type=EventType.TEXT_DELTA,
            actor=actor,
            session_id=session_id,
            block=BlockInfo(index=index),
            text=text,
        )

    # ---- 工厂方法:工具 ----

    @classmethod
    def tool_use(cls, actor: Actor, session_id: int, index: int, tool: ToolInfo) -> StreamEvent:
        return cls(
            type=EventType.TOOL_USE,
            actor=actor,
            session_id=session_id,
            block=BlockInfo(index=index),
            tool=tool,
        )

    @classmethod
    def tool_result(cls, actor: Actor, session_id: int, tool: ToolInfo) -> StreamEvent:
        return cls(type=EventType.TOOL_RESULT, actor=actor, session_id=session_id, tool=tool)

    @classmethod
    def interaction_request(
        cls,
        actor: Actor,
        session_id: int,
        interaction: InteractionInfo,
    ) -> StreamEvent:
        return cls(
            type=EventType.INTERACTION_REQUEST,
            actor=actor,
            session_id=session_id,
            interaction=interaction,
        )

    # ---- 工厂方法:错误 ----

    @classmethod
    def error_event(cls, actor: Actor, session_id: int, error: ErrorInfo) -> StreamEvent:
        return cls(type=EventType.ERROR, actor=actor, session_id=session_id, error=error)

    # ---- 工厂方法:Workflow 编排进度 ----

    @classmethod
    def workflow_progress(
        cls, actor: Actor, session_id: int, progress: WorkflowProgressInfo
    ) -> StreamEvent:
        return cls(
            type=EventType.WORKFLOW_PROGRESS,
            actor=actor,
            session_id=session_id,
            progress=progress,
        )

    def to_dict(self) -> dict[str, Any]:
        """序列化为 SSE 帧。turn_start 用完整 actor(带 task/team),其余用精简 actor。"""
        if self.type is EventType.TURN_START:
            actor_dict = self.actor.to_dict_full()
        else:
            actor_dict = self.actor.to_dict_compact()
        data: dict[str, Any] = {
            "type": self.type.value,
            "session_id": self.session_id,
            "actor": actor_dict,
        }
        if self.sequence is not None:
            data["sequence"] = self.sequence
        if self.block is not None:
            data["block"] = self.block.to_dict()
        if self.tool is not None:
            data["tool"] = self.tool.to_dict()
        if self.interaction is not None:
            data["interaction"] = self.interaction.to_dict()
        if self.usage is not None:
            data["usage"] = self.usage.to_dict()
        if self.error is not None:
            data["error"] = self.error.to_dict()
        if self.progress is not None:
            data["progress"] = self.progress.to_dict()
        if self.text is not None:
            data["text"] = self.text
        if self.stop_reason is not None:
            data["stop_reason"] = self.stop_reason
        return data


@dataclass
class RuntimeEvent:
    """会话级控制事件(不属于某个 actor 的产出)。

    用于前端建立连接 / 拿 session 元信息,典型为 session_ready。
    与 StreamEvent 并行存在;sequence 同样由 StreamBus 注入。
    """

    type: str
    data: dict[str, Any] = field(default_factory=dict)
    sequence: int | None = None

    @classmethod
    def session_ready(cls, session_id: int, title: str, status: str) -> RuntimeEvent:
        """会话就绪事件:前端据此拿 session 元信息建立 UI。

        首轮流式运行与审批恢复复用同一份 payload,字段名收在此处避免调用点各写一遍。
        参数取标量而非 ORM 对象,保持 core 层不依赖 models。
        """
        return cls(
            type="session_ready",
            data={"session_id": session_id, "title": title, "status": status},
        )

    @classmethod
    def task_snapshot(
        cls, session_id: int, tasks: list[dict[str, Any]], reason: str | None = None
    ) -> RuntimeEvent:
        """会话级任务全量快照:前端收到后整体替换本地任务树(不做增量 merge)。

        tasks 为该 session 下全量任务的序列化列表(含 id/subject/status/owner/
        blocked_by 等),reason 仅作前端调试/动画提示(baseline/created/updated)。
        任务是 session 级状态、不属于任何 actor 的产出,故走 RuntimeEvent 而非 StreamEvent。
        """
        data: dict[str, Any] = {"session_id": session_id, "tasks": tasks}
        if reason is not None:
            data["reason"] = reason
        return cls(type="task_snapshot", data=data)

    @classmethod
    def tool_sources(cls, session_id: int, faults: list[dict[str, Any]]) -> RuntimeEvent:
        """本回合不可用的作用域工具来源(如 MCP server),只在有故障时于 turn_start 之后发出。

        faults 每项为 {source, server_id, kind, message}:message 是可直接展示的中文,
        不带地址、请求头或异常细节;auth_required 也不带授权地址,前端凭 server_id 自己发起授权。
        """
        return cls(type="tool_sources", data={"session_id": session_id, "faults": faults})

    @classmethod
    def input_claimed(
        cls,
        session_id: int,
        turn_id: str,
        message_id: int,
        input_ids: Sequence[int],
        client_input_ids: Sequence[str | None],
    ) -> RuntimeEvent:
        """排队的用户发言在轮次边界被认领入史(P3):input_ids 是合并进同一条 user 消息的输入,按到达先后;
        client_input_ids 与它平行,是客户端提交时带的发言ID(没有提供的为 None)。

        只在提交之后发出,sequence 即这条消息的落库水位(stream_offset);前端据此结束这些发言的「排队中」显示。
        """
        if len(input_ids) != len(client_input_ids):
            raise ValueError("input_ids 与 client_input_ids 必须一一对应")
        return cls(
            type="input_claimed",
            data={
                "session_id": session_id,
                "turn_id": turn_id,
                "message_id": message_id,
                "input_ids": list(input_ids),
                "client_input_ids": list(client_input_ids),
            },
        )

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {"type": self.type, "data": self.data}
        if self.sequence is not None:
            result["sequence"] = self.sequence
        return result


# 执行结束事件允许的状态:取消记为 interrupted 并带 cancelled=true。
# needs_attention：结果未知且不可重放，运行停在需要人工处理（取值原样暴露给前端，docs/short-transaction-design.md P4）。
RUN_END_STATUSES = frozenset(
    {"completed", "awaiting_interaction", "failed", "interrupted", "needs_attention"}
)


@dataclass
class RunEvent:
    """一次执行的边界事件,扁平序列化,turn_id 是订阅方定位执行的唯一键。

    run_started 是每次执行写入 Stream 的第一帧;run_end 在本次执行全部事件
    (含唤醒队友产生的事件)之后写入,订阅方读到即结束本次 SSE。
    run_resumed 紧跟续跑执行的 run_started:attempt 是执行尝试次数,watermark 是落库水位,
    订阅方丢弃水位之后已流式显示的内容(上一次尝试没落库的部分,续跑会重新产出)。
    actor_watermarks 按 actor.run_id 给出各子运行自己的落库水位,覆盖这些 actor 的 watermark:并行成员交错写事件流,
    回合的水位分不开它们——已结束的成员保留到结束时的水位,没结束的(续跑重新执行或放弃)整段丢弃(水位 0)。
    """

    type: str
    turn_id: str
    session_id: int | None = None
    status: str | None = None
    cancelled: bool = False
    expired: bool = False
    attempt: int | None = None
    watermark: int | None = None
    actor_watermarks: dict[str, int] | None = None
    sequence: int | None = None

    @classmethod
    def run_started(cls, turn_id: str, session_id: int) -> RunEvent:
        return cls(type="run_started", turn_id=turn_id, session_id=session_id)

    @classmethod
    def run_resumed(
        cls,
        turn_id: str,
        *,
        attempt: int,
        watermark: int,
        actor_watermarks: Mapping[str, int] | None = None,
    ) -> RunEvent:
        return cls(
            type="run_resumed",
            turn_id=turn_id,
            attempt=attempt,
            watermark=watermark,
            actor_watermarks=dict(actor_watermarks) if actor_watermarks else None,
        )

    @classmethod
    def run_end(
        cls,
        turn_id: str,
        status: str,
        *,
        cancelled: bool = False,
        expired: bool = False,
    ) -> RunEvent:
        if status not in RUN_END_STATUSES:
            raise ValueError(f"run_end 状态无效: {status}")
        return cls(
            type="run_end",
            turn_id=turn_id,
            status=status,
            cancelled=cancelled,
            expired=expired,
        )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"type": self.type, "turn_id": self.turn_id}
        if self.session_id is not None:
            data["session_id"] = self.session_id
        if self.status is not None:
            data["status"] = self.status
        if self.cancelled:
            data["cancelled"] = True
        if self.expired:
            data["expired"] = True
        if self.attempt is not None:
            data["attempt"] = self.attempt
        if self.watermark is not None:
            data["watermark"] = self.watermark
        if self.actor_watermarks:
            data["actor_watermarks"] = dict(self.actor_watermarks)
        if self.sequence is not None:
            data["sequence"] = self.sequence
        return data


# 事件总线接受的全部事件对象。
type BusEvent = StreamEvent | RuntimeEvent | RunEvent
