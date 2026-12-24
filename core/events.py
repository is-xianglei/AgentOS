"""流式事件的类型化定义；线路格式与归属规则见 docs/stream-attribution-design.md。

所有事件封装为对象,不裸传 dict,通过 to_dict() 序列化为 SSE 帧;
sequence 由 StreamBus 在入队时注入,不在对象构造期填充。

三类信封:
1. StreamEvent —— 产出者的生命周期、内容、工具、交互、错误和编排进度事件。归属是 MAIN(本条流的主线:
   主 Agent、Workflow 编排者或该激活的队友,线路上不带归属)或 SubRun(子代理、Workflow 成员,线路上包进
   subagent_event 外层),外层包装只在 StreamEvent.to_dict 一处完成。
2. RuntimeEvent —— 会话级控制事件(如 session_ready),不属于任何产出者,没有归属参数。
3. RunEvent —— 一次执行的边界事件(run_started / run_resumed / run_end),由执行包装层写入,
   业务代码不直接构造,同样没有归属参数。

Actor 是内部身份(Hook、工具网关、编排上下文按它区分产出者种类),不上线路。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Any
from uuid import UUID

from pydantic_core import to_jsonable_python

from core.context_usage import ContextWindow


class ActorRole(str, Enum):
    """内部身份的绝对种类(不随团队层级变化),Hook 与工具网关据此区分产出者。"""

    ORCHESTRATOR = "orchestrator"  # 会话主循环与 Workflow 编排者
    SUBAGENT = "subagent"  # Agent 工具派的一次性子代理与 Workflow 成员
    TEAMMATE = "teammate"  # TeamSpawn 派的持久成员


class EventType(str, Enum):
    """StreamEvent 的事件类型:主线帧的 type,子运行帧(subagent_event)的 sub_type。

    interaction_request 与 workflow_progress 只出现在主线,子运行构造即抛错。
    """

    TURN_START = "turn_start"
    TURN_END = "turn_end"
    CONTEXT_USAGE = "context_usage"
    BLOCK_START = "block_start"
    BLOCK_STOP = "block_stop"
    THINKING_DELTA = "thinking_delta"
    TEXT_DELTA = "text_delta"
    TOOL_USE = "tool_use"
    TOOL_RESULT = "tool_result"
    INTERACTION_REQUEST = "interaction_request"
    ERROR = "error"
    WORKFLOW_PROGRESS = "workflow_progress"


# 子运行帧在线路上的 type;原事件名放在 sub_type。
SUBAGENT_EVENT_TYPE = "subagent_event"

# 子运行不会产出的事件类型:子代理与成员不能发起人工交互,编排进度只由编排者产出。
_MAIN_ONLY_TYPES = frozenset({
    EventType.INTERACTION_REQUEST,
    EventType.WORKFLOW_PROGRESS,
    EventType.CONTEXT_USAGE,
})


class BlockType(str, Enum):
    """内容块类型。"""

    THINKING = "thinking"
    TEXT = "text"
    TOOL_USE = "tool_use"


@dataclass(frozen=True)
class Actor:
    """内部身份:role 是绝对种类,name 是运行标识(主循环固定 'orchestrator',子代理为 spec 的运行标识,
    队友为成员名)。只交给 Hook、工具网关与编排上下文,不上线路;线路上的归属见 MainLine / SubRun。
    """

    role: ActorRole
    name: str


# 主循环来源常量,避免到处手写。
ORCHESTRATOR_ACTOR = Actor(role=ActorRole.ORCHESTRATOR, name="orchestrator")


def subagent_run_key(run_id: UUID) -> str:
    """一次子运行(subagent_runs.id)的 sub_run_id:流里的 SubRun、run_resumed 的 sub_run_watermarks 与
    REST 的 sub_run_id 都由它生成,格式只定义在这一处。"""
    return f"run-{run_id}"


def subagent_actor(name: str) -> Actor:
    """一次性子代理或 Workflow 成员的内部身份,name 是 spec 的运行标识。"""
    return Actor(role=ActorRole.SUBAGENT, name=name)


def teammate_actor(name: str) -> Actor:
    """持久成员的内部身份,name 是成员名。"""
    return Actor(role=ActorRole.TEAMMATE, name=name)


class MainLine(Enum):
    """主线归属:本条流的主产出者(主 Agent 回合里是主 Agent,Workflow 回合里是编排者,队友激活流里是该队友)。

    只有一个取值 MAIN;用枚举而不是 None 表示主线,和类型显式区分主线与子运行。
    """

    MAIN = "main"


MAIN = MainLine.MAIN


@dataclass(frozen=True)
class SubRun:
    """子运行归属:一次 SubAgentRunner.run(Agent 工具派的子代理、委派的自建 Agent 或 Workflow 成员)。

    parent_id 是父键:Agent 子代理为发起它的 tool_use id,Workflow 成员为 member:{agent_id},都等于
    subagent_runs.tool_use_id;sub_run_id 由 subagent_run_key 生成;agent_id 是数据库 Agent 主键(内置子代理
    为 None);agent_name 是显示名(数据库 Agent 为 agents.name 原文,内置子代理为 agent_type 值)。
    四个字段在线路上每帧都输出,构造期拒绝空串。
    """

    parent_id: str
    sub_run_id: str
    agent_id: UUID | None
    agent_name: str

    def __post_init__(self) -> None:
        for name in ("parent_id", "sub_run_id", "agent_name"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value:
                raise ValueError(f"子运行归属的 {name} 不得为空")


# StreamEvent 的归属:主线常量或某个子运行。
type Attribution = MainLine | SubRun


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
    tool_use_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "request_id": self.request_id,
            "suspension_id": self.suspension_id,
            "kind": self.kind,
            "schema_version": self.schema_version,
            "request_payload": self.request_payload,
        }
        if self.tool_use_id is not None:
            data["tool_use_id"] = self.tool_use_id
        return data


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
    # 兼容网关有时只回传一项。标志仅供合并窗口时使用，保持 turn_end 的原有整数契约。
    input_tokens_known: bool = True
    output_tokens_known: bool = True

    @classmethod
    def from_counts(
        cls,
        *,
        input_tokens: object,
        output_tokens: object,
        cache_creation_input_tokens: object = None,
        cache_read_input_tokens: object = None,
        input_includes_cache: bool = True,
    ) -> Usage | None:
        """只采信非负整数，缺失字段不覆盖已知的窗口用量。"""
        if type(input_tokens) is not int or input_tokens < 0:
            input_tokens = None
        if type(output_tokens) is not int or output_tokens < 0:
            output_tokens = None
        if type(cache_creation_input_tokens) is not int or cache_creation_input_tokens < 0:
            cache_creation_input_tokens = 0
        if type(cache_read_input_tokens) is not int or cache_read_input_tokens < 0:
            cache_read_input_tokens = 0
        # 非空请求的总输入不可能为零。Anthropic 将缓存另计，未缓存部分允许为零。
        has_cache = cache_creation_input_tokens > 0 or cache_read_input_tokens > 0
        if input_tokens == 0 and (input_includes_cache or not has_cache):
            input_tokens = None
        if input_tokens is None and output_tokens is None:
            return None
        return cls(
            input_tokens=input_tokens or 0,
            output_tokens=output_tokens or 0,
            cache_creation_input_tokens=cache_creation_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            input_tokens_known=input_tokens is not None,
            output_tokens_known=output_tokens is not None,
        )

    def context_input_tokens(self, provider: str | None) -> int | None:
        """Anthropic 的缓存另计，OpenAI 已计入输入。保留原始计费字段供 turn_end 使用。"""
        if not self.input_tokens_known:
            return None
        tokens = self.input_tokens
        if provider == "anthropic":
            tokens += self.cache_creation_input_tokens + self.cache_read_input_tokens
        return tokens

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

    member 阶段必带 agent_id 与 member_id(成员卡的父键 member:{agent_id},与成员子运行的 parent_id 相同);
    member_name 通常同时携带,但配置期失败(成员停用/软删/不存在)时拿不到 Agent 名,允许为 None。
    routing/done 带被选中的 agent_id,但不是成员节点,不带 member_id;
    ordinal/total 仅 Sequential 的 member 阶段携带(1 起算)。不带成员输出正文与路由理由。
    """

    phase: WorkflowPhase
    status: WorkflowProgressStatus
    agent_id: UUID | None = None
    member_name: str | None = None
    ordinal: int | None = None
    total: int | None = None
    member_id: str | None = None

    def __post_init__(self) -> None:
        """构造期拦下非法字段组合,让契约在类型层而非前端状态机里暴露。"""
        if self.phase is WorkflowPhase.MEMBER:
            # 不强制 member_name:配置期失败时无从获取。
            if self.agent_id is None:
                raise ValueError("member 阶段的进度事件必须携带 agent_id")
            if not self.member_id:
                raise ValueError("member 阶段的进度事件必须携带 member_id")
            return
        if self.ordinal is not None or self.total is not None:
            raise ValueError(f"{self.phase.value} 阶段的进度事件不得携带 ordinal / total")
        if self.member_id is not None:
            raise ValueError(f"{self.phase.value} 阶段的进度事件不得携带 member_id")

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"phase": self.phase.value, "status": self.status.value}
        if self.agent_id is not None:
            data["agent_id"] = str(self.agent_id)
        if self.member_name is not None:
            data["member_name"] = self.member_name
        if self.ordinal is not None:
            data["ordinal"] = self.ordinal
        if self.total is not None:
            data["total"] = self.total
        if self.member_id is not None:
            data["member_id"] = self.member_id
        return data


@dataclass
class StreamEvent:
    """产出者级流式协议事件的统一载体。

    type 决定携带哪些 payload 子对象;origin 是归属(MAIN 或 SubRun),线路包装由 to_dict 统一完成;
    task 只在子运行的 turn_start 携带(子运行收到的完整 prompt);sequence 由 StreamBus 注入。
    用工厂方法构造,不直接填字段;__post_init__ 拦下非法的归属与字段组合。
    """

    type: EventType
    origin: Attribution
    session_id: UUID
    block: BlockInfo | None = None
    tool: ToolInfo | None = None
    interaction: InteractionInfo | None = None
    usage: Usage | None = None
    error: ErrorInfo | None = None
    text: str | None = None
    stop_reason: str | None = None
    progress: WorkflowProgressInfo | None = None
    task: str | None = None
    sequence: int | None = None
    context_window: ContextWindow | None = None
    context_updated_at: datetime | None = None

    def __post_init__(self) -> None:
        """构造期校验归属:reducer 的「子运行 error 即收口」与外层字段齐全都依赖这里,不靠约定。"""
        if not isinstance(self.origin, (MainLine, SubRun)):
            raise TypeError(f"事件归属必须是 MAIN 或 SubRun,实际为 {type(self.origin).__name__}")
        if self.origin is MAIN:
            if self.task is not None:
                raise ValueError("主线事件不得携带 task")
            return
        if self.type in _MAIN_ONLY_TYPES:
            raise ValueError(f"子运行不得产出 {self.type.value} 事件")
        if self.type is EventType.TURN_START:
            if self.task is None:
                raise ValueError("子运行的 turn_start 必须携带 task")
        elif self.task is not None:
            raise ValueError("只有子运行的 turn_start 携带 task")
        if self.type is EventType.ERROR and (self.error is None or not self.error.fatal):
            raise ValueError("子运行的 error 必须是终止错误(fatal=true)")

    # ---- 工厂方法:生命周期 ----

    @classmethod
    def turn_start(
        cls, origin: Attribution, session_id: UUID, *, task: str | None = None
    ) -> StreamEvent:
        return cls(type=EventType.TURN_START, origin=origin, session_id=session_id, task=task)

    @classmethod
    def turn_end(
        cls, origin: Attribution, session_id: UUID, stop_reason: str | None, usage: Usage | None
    ) -> StreamEvent:
        return cls(
            type=EventType.TURN_END,
            origin=origin,
            session_id=session_id,
            stop_reason=stop_reason,
            usage=usage,
        )

    @classmethod
    def context_usage(cls, session_id: UUID, window: ContextWindow) -> StreamEvent:
        return cls(
            type=EventType.CONTEXT_USAGE,
            origin=MAIN,
            session_id=session_id,
            context_window=window,
            context_updated_at=datetime.now(UTC),
        )

    # ---- 工厂方法:内容块 ----

    @classmethod
    def block_start(
        cls, origin: Attribution, session_id: UUID, index: int, block_type: BlockType
    ) -> StreamEvent:
        return cls(
            type=EventType.BLOCK_START,
            origin=origin,
            session_id=session_id,
            block=BlockInfo(index=index, block_type=block_type),
        )

    @classmethod
    def block_stop(cls, origin: Attribution, session_id: UUID, index: int) -> StreamEvent:
        return cls(
            type=EventType.BLOCK_STOP,
            origin=origin,
            session_id=session_id,
            block=BlockInfo(index=index),
        )

    # ---- 工厂方法:内容增量 ----

    @classmethod
    def thinking_delta(
        cls, origin: Attribution, session_id: UUID, index: int, text: str
    ) -> StreamEvent:
        return cls(
            type=EventType.THINKING_DELTA,
            origin=origin,
            session_id=session_id,
            block=BlockInfo(index=index),
            text=text,
        )

    @classmethod
    def text_delta(cls, origin: Attribution, session_id: UUID, index: int, text: str) -> StreamEvent:
        return cls(
            type=EventType.TEXT_DELTA,
            origin=origin,
            session_id=session_id,
            block=BlockInfo(index=index),
            text=text,
        )

    # ---- 工厂方法:工具 ----

    @classmethod
    def tool_use(
        cls, origin: Attribution, session_id: UUID, index: int, tool: ToolInfo
    ) -> StreamEvent:
        return cls(
            type=EventType.TOOL_USE,
            origin=origin,
            session_id=session_id,
            block=BlockInfo(index=index),
            tool=tool,
        )

    @classmethod
    def tool_result(cls, origin: Attribution, session_id: UUID, tool: ToolInfo) -> StreamEvent:
        return cls(type=EventType.TOOL_RESULT, origin=origin, session_id=session_id, tool=tool)

    @classmethod
    def interaction_request(
        cls,
        origin: Attribution,
        session_id: UUID,
        interaction: InteractionInfo,
    ) -> StreamEvent:
        return cls(
            type=EventType.INTERACTION_REQUEST,
            origin=origin,
            session_id=session_id,
            interaction=interaction,
        )

    # ---- 工厂方法:错误 ----

    @classmethod
    def error_event(cls, origin: Attribution, session_id: UUID, error: ErrorInfo) -> StreamEvent:
        return cls(type=EventType.ERROR, origin=origin, session_id=session_id, error=error)

    # ---- 工厂方法:Workflow 编排进度 ----

    @classmethod
    def workflow_progress(
        cls, origin: Attribution, session_id: UUID, progress: WorkflowProgressInfo
    ) -> StreamEvent:
        return cls(
            type=EventType.WORKFLOW_PROGRESS,
            origin=origin,
            session_id=session_id,
            progress=progress,
        )

    def to_dict(self) -> dict[str, Any]:
        """序列化为 SSE 帧,线路归属的唯一包装点。

        主线:type、session_id、sequence 之后平铺载荷,不带归属。
        子运行:type 固定为 subagent_event,原事件名放进 sub_type;session_id、sequence 之后是
        parent_id、sub_run_id、agent_id、agent_name 四个外层字段(agent_id 为 None 时照样输出),
        turn_start 另带 task,最后平铺与主线同名事件逐字相同的载荷。
        """
        origin = self.origin
        if isinstance(origin, SubRun):
            data: dict[str, Any] = {
                "type": SUBAGENT_EVENT_TYPE,
                "sub_type": self.type.value,
                "session_id": str(self.session_id),
            }
            if self.sequence is not None:
                data["sequence"] = self.sequence
            data["parent_id"] = origin.parent_id
            data["sub_run_id"] = origin.sub_run_id
            data["agent_id"] = str(origin.agent_id) if origin.agent_id is not None else None
            data["agent_name"] = origin.agent_name
            if self.task is not None:
                data["task"] = self.task
        else:
            data = {"type": self.type.value, "session_id": str(self.session_id)}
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
        if self.context_window is not None and self.context_updated_at is not None:
            data["context_window"] = self.context_window.to_dict(self.context_updated_at)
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
    """会话级控制事件(不属于任何产出者,没有归属)。

    用于前端建立连接 / 拿 session 元信息,典型为 session_ready。
    与 StreamEvent 并行存在;sequence 同样由 StreamBus 注入。
    """

    type: str
    data: dict[str, Any] = field(default_factory=dict)
    sequence: int | None = None

    @classmethod
    def session_ready(cls, session_id: UUID, title: str, status: str) -> RuntimeEvent:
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
        cls, session_id: UUID, tasks: list[dict[str, Any]], reason: str | None = None
    ) -> RuntimeEvent:
        """会话级任务全量快照:前端收到后整体替换本地任务树(不做增量 merge)。

        tasks 为该 session 下全量任务的序列化列表(含 id/subject/status/owner/
        blocked_by 等),reason 仅作前端调试/动画提示(baseline/created/updated)。
        任务是 session 级状态、不属于任何产出者,故走 RuntimeEvent 而非 StreamEvent。
        """
        data: dict[str, Any] = {"session_id": session_id, "tasks": tasks}
        if reason is not None:
            data["reason"] = reason
        return cls(type="task_snapshot", data=data)

    @classmethod
    def tool_sources(cls, session_id: UUID, faults: list[dict[str, Any]]) -> RuntimeEvent:
        """本回合不可用的作用域工具来源(如 MCP server),只在有故障时于 turn_start 之后发出。

        faults 每项为 {source, server_id, kind, message}:message 是可直接展示的中文,
        不带地址、请求头或异常细节;auth_required 也不带授权地址,前端凭 server_id 自己发起授权。
        """
        return cls(type="tool_sources", data={"session_id": session_id, "faults": faults})

    @classmethod
    def input_claimed(
        cls,
        session_id: UUID,
        turn_id: str,
        message_id: UUID,
        input_ids: Sequence[UUID],
        client_input_ids: Sequence[str | None],
    ) -> RuntimeEvent:
        """排队的用户发言在轮次边界被认领入史(P3):input_ids 是合并进同一条 user 消息的输入,按到达先后;
        client_input_ids 与它平行,是客户端提交时带的发言ID(没有提供的为 None)。

        数据库会话写入后立即发出,sequence 即这条消息的事件水位(stream_offset);前端据此结束这些发言的「排队中」显示。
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
        result: dict[str, Any] = {"type": self.type, "data": to_jsonable_python(self.data)}
        if self.sequence is not None:
            result["sequence"] = self.sequence
        return result


# 执行结束事件允许的状态:取消记为 interrupted 并带 cancelled=true。
# needs_attention：结果未知且不可重放，运行停在需要人工处理；状态值会原样发给前端。
RUN_END_STATUSES = frozenset(
    {"completed", "awaiting_interaction", "failed", "interrupted", "needs_attention"}
)


MODEL_ATTEMPT_DISCARDED = "model_attempt_discarded"


@dataclass
class RunEvent:
    """一次执行的边界事件,扁平序列化,turn_id 是订阅方定位执行的唯一键。

    run_started 是每次执行写入 Stream 的第一帧;run_end 在本次执行全部事件
    (含唤醒队友产生的事件)之后写入,订阅方读到即结束本次 SSE。
    run_resumed 紧跟续跑执行的 run_started:attempt 是执行尝试次数,watermark 是落库水位,
    订阅方丢弃水位之后已流式显示的内容(上一次尝试没落库的部分,续跑会重新产出)。
    sub_run_watermarks 按 sub_run_id 给出各子运行自己的落库水位,覆盖这些子运行的 watermark:并行成员交错写事件流,
    回合的水位分不开它们——已结束的成员保留到结束时的水位,没结束的(续跑重新执行或放弃)整段丢弃(水位 0)。
    只有 Workflow 续跑带它;主 Agent 续跑不带,子运行按回合的 watermark 丢弃。
    """

    type: str
    turn_id: str
    session_id: UUID | None = None
    status: str | None = None
    cancelled: bool = False
    expired: bool = False
    attempt: int | None = None
    watermark: int | None = None
    sub_run_watermarks: dict[str, int] | None = None
    sequence: int | None = None

    @classmethod
    def run_started(cls, turn_id: str, session_id: UUID) -> RunEvent:
        return cls(type="run_started", turn_id=turn_id, session_id=session_id)

    @classmethod
    def model_attempt_discarded(cls, turn_id: str, watermark: int) -> RunEvent:
        """内部事件：撤回主线本次模型生成的内容，订阅方收到对应快照。"""
        return cls(type=MODEL_ATTEMPT_DISCARDED, turn_id=turn_id, watermark=watermark)

    @classmethod
    def run_resumed(
        cls,
        turn_id: str,
        *,
        attempt: int,
        watermark: int,
        sub_run_watermarks: Mapping[str, int] | None = None,
    ) -> RunEvent:
        return cls(
            type="run_resumed",
            turn_id=turn_id,
            attempt=attempt,
            watermark=watermark,
            sub_run_watermarks=dict(sub_run_watermarks) if sub_run_watermarks else None,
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
            data["session_id"] = str(self.session_id)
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
        if self.sub_run_watermarks:
            data["sub_run_watermarks"] = dict(self.sub_run_watermarks)
        if self.sequence is not None:
            data["sequence"] = self.sequence
        return data


# 事件总线接受的全部事件对象。
type BusEvent = StreamEvent | RuntimeEvent | RunEvent
