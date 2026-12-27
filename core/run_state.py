"""Turn 渲染状态的纯函数 reducer:fold(state, event) -> state;规则见 docs/stream-attribution-design.md 第 6 节。

run_snapshot 帧的 state 即 TurnState.to_dict(),是给前端的契约(字段恒定输出):

    turn_id / session_id      本 turn 与所属会话
    status                    null(尚无执行) | running | awaiting_interaction
                              | completed | failed | interrupted | needs_attention,取最近一次执行
    cancelled                 最近一次执行是否被用户取消
    execution_start_offset    最近一次 run_started 的 sequence
    run_end                   最近一次执行的 run_end 事件原文;null 表示执行未结束
    last_offset               已折叠的最大 sequence,续播事件从其后开始
    truncated                 Stream 头部已不可得(过期或裁剪),早期内容需走消息历史接口
    session                   最近一次 session_ready.data
    application_development_ready 最近一次创建的开发会话入口
    application_ui_command    等待回执的页面命令，重连时沿用原命令 ID
    tasks                     最新 task_snapshot.data.tasks(全量替换语义)
    interaction               待处理的 interaction_request.interaction;已答复、被取消(交互取消
                              接口或停止按钮补写的 run_end(interrupted, cancelled=true))或执行以
                              awaiting_interaction 之外的状态结束后为 null,不保留「已取消」的交互
    workflow                  workflow_progress 节点列表,member 按 member_id、其余按 phase 去重保序
    collaboration             最近一次团队协作进度，包含分工、交付、验收和构建版本
    errors                    [{error, sequence}],只放主线的 error,按出现顺序累积
    context_usage             最近一次主 Agent 模型调用的 context_window 快照，未收到时为 null
    context_usage_sequence    该快照的事件序号，续跑时与已落库的水位比较
    main                      主线(本条流的主产出者){segment, in_turn, usage, stop_reason, blocks}
        segment               主线已开始的 turn_start 次数;交互恢复、续跑后块 index 从 0 重新编号,
                              故主线块以 (segment, index) 定位
        in_turn               turn_start 之后、turn_end 之前
        usage / stop_reason   最近一次 turn_end 携带的值
        blocks                [{segment, index, kind, text, closed, tool, result,
                                sequence, result_sequence}]
            kind              text | thinking | tool_use
            text              text / thinking 的累积文本
            tool              tool_use 的 {id, name, input}
            result            对应 tool_result 的 {id, name, output, is_error}
            sequence          建块事件的 sequence;旧 projection 缺失时为 null
            result_sequence   tool_result 事件的 sequence;未见结果时为 null
    sub_runs                  子运行(subagent_event)平铺列表,按首次出现的先后
                              [{sub_run_id, parent_id, agent_id, agent_name, task, in_turn, usage,
                                stop_reason, errors, blocks}]
        parent_id 等          外层字段,以首帧为准;parent_id 是父卡的 tool.id 或 member_id
        task                  子运行 turn_start 的 task;没见到 turn_start(头部被裁剪)时为 null
        in_turn               见到任何子运行帧即为 true,由它自己的 turn_end / error 或
                              run_end / run_resumed 收口(置 false)
        errors                [{error, sequence}],只放该子运行的 error(恒为终止错误)
        blocks                同主线块,但不带 segment:一次子运行只有一个 turn_start,(sub_run_id, index) 已唯一
    inputs                    本 turn 在轮次边界认领入史的排队发言 [{message_id, input_ids, client_input_ids,
                              sequence}],取自 input_claimed,按出现顺序;client_input_ids 与 input_ids 平行(客户端
                              没有提供的为 null);起始发言不在其中(它随建回合认领,没有事件)

收口只把子运行的 in_turn 置为 false,不改 usage、stop_reason 与块;前端据此区分进行中、正常结束、失败与中断。
tool_result 只在同一条 lane(主线或同一个子运行)内按 tool.id 回溯,主线与子运行、兄弟子运行之间不互相匹配。

取消时据 sequence 判断主线块属于哪次执行、属于哪次 LLM 调用,把尚未落库的部分写回消息历史。
续跑执行在 run_started 之后发 run_resumed(attempt, watermark):折叠时丢弃落库水位之后、本次执行之前的块
与工具结果,它们是上一次尝试没落库的内容,续跑会重新产出。sub_run_watermarks 按 sub_run_id 给出子运行自己的
落库水位,覆盖这些子运行的 watermark(并行的 Workflow 成员交错写事件流,只有逐个子运行才分得开)。

折叠规则:sequence 不大于 last_offset 的事件直接忽略(重复或迟到),
因此「快照 + 其后事件」与「从头折叠全部事件」结果一致。fold 不修改入参。
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Any, Protocol

from core.context_usage import restore_context_window
from core.events import MODEL_ATTEMPT_DISCARDED, SUBAGENT_EVENT_TYPE


@dataclass(frozen=True)
class Block:
    """一个内容块;tool_result 挂在对应 tool_use 块的 result 上。子运行的块就是它,主线的块是带 segment 的 MainBlock。"""

    index: int
    kind: str
    text: str = ""
    closed: bool = False
    tool: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    sequence: int | None = None
    result_sequence: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "kind": self.kind,
            "text": self.text,
            "closed": self.closed,
            "tool": self.tool,
            "result": self.result,
            "sequence": self.sequence,
            "result_sequence": self.result_sequence,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Block:
        return cls(**_block_fields(data))


@dataclass(frozen=True)
class MainBlock(Block):
    """主线的内容块:主线每次执行新建装配器、index 从 0 编,以 (segment, index) 定位。"""

    segment: int = field(kw_only=True)

    def to_dict(self) -> dict[str, Any]:
        return {"segment": self.segment, **super().to_dict()}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> MainBlock:
        return cls(segment=data["segment"], **_block_fields(data))


def _block_fields(data: Mapping[str, Any]) -> dict[str, Any]:
    """两种块共有字段的反序列化;缺省值兼容字段补齐之前写下的 projection。"""
    return {
        "index": data["index"],
        "kind": data["kind"],
        "text": data.get("text", ""),
        "closed": data.get("closed", False),
        "tool": data.get("tool"),
        "result": data.get("result"),
        "sequence": data.get("sequence"),
        "result_sequence": data.get("result_sequence"),
    }


class _Lane(Protocol):
    """块处理函数的作用对象:主线或一个子运行。两者只在块定位与建块上不同。"""

    @property
    def blocks(self) -> tuple[Block, ...]: ...

    def find_block(self, index: int) -> int | None: ...

    def new_block(
        self,
        index: int,
        kind: str,
        *,
        text: str = "",
        closed: bool = False,
        tool: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        sequence: int | None = None,
        result_sequence: int | None = None,
    ) -> Block: ...


@dataclass(frozen=True)
class MainState:
    """主线在本 turn 内的渲染状态:本条流只有一条主线。"""

    segment: int = 0
    in_turn: bool = False
    usage: dict[str, Any] | None = None
    stop_reason: str | None = None
    blocks: tuple[MainBlock, ...] = ()

    def find_block(self, index: int) -> int | None:
        """在当前 segment 内按 index 找块的位置;倒序查找,重复的 index 以最新建的块为准。"""
        for position in reversed(range(len(self.blocks))):
            block = self.blocks[position]
            if block.segment == self.segment and block.index == index:
                return position
        return None

    def new_block(
        self,
        index: int,
        kind: str,
        *,
        text: str = "",
        closed: bool = False,
        tool: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        sequence: int | None = None,
        result_sequence: int | None = None,
    ) -> MainBlock:
        return MainBlock(
            segment=self.segment,
            index=index,
            kind=kind,
            text=text,
            closed=closed,
            tool=tool,
            result=result,
            sequence=sequence,
            result_sequence=result_sequence,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "segment": self.segment,
            "in_turn": self.in_turn,
            "usage": self.usage,
            "stop_reason": self.stop_reason,
            "blocks": [block.to_dict() for block in self.blocks],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> MainState:
        return cls(
            segment=data.get("segment", 0),
            in_turn=data.get("in_turn", False),
            usage=data.get("usage"),
            stop_reason=data.get("stop_reason"),
            blocks=tuple(MainBlock.from_dict(item) for item in data.get("blocks", ())),
        )


@dataclass(frozen=True)
class SubRunState:
    """一个子运行在本 turn 内的渲染状态;外层字段以首帧为准。

    见到它的任何一帧都说明它在跑,故 in_turn 起始为 true(头部被裁剪、首帧不是 turn_start 时同样如此),
    由它自己的 turn_end / error 或 run_end / run_resumed 收口。
    """

    sub_run_id: str
    parent_id: str
    agent_id: str | None
    agent_name: str
    task: str | None = None
    in_turn: bool = True
    usage: dict[str, Any] | None = None
    stop_reason: str | None = None
    errors: tuple[dict[str, Any], ...] = ()
    blocks: tuple[Block, ...] = ()

    @classmethod
    def first_seen(cls, event: Mapping[str, Any]) -> SubRunState:
        """按子运行帧的外层字段建项(四个字段每帧都带,构造期已保证非空)。"""
        return cls(
            sub_run_id=event.get("sub_run_id"),
            parent_id=event.get("parent_id"),
            agent_id=event.get("agent_id"),
            agent_name=event.get("agent_name"),
        )

    def find_block(self, index: int) -> int | None:
        """在本子运行内按 index 找块的位置;倒序查找,重复的 index 以最新建的块为准。"""
        for position in reversed(range(len(self.blocks))):
            if self.blocks[position].index == index:
                return position
        return None

    def new_block(
        self,
        index: int,
        kind: str,
        *,
        text: str = "",
        closed: bool = False,
        tool: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        sequence: int | None = None,
        result_sequence: int | None = None,
    ) -> Block:
        return Block(
            index=index,
            kind=kind,
            text=text,
            closed=closed,
            tool=tool,
            result=result,
            sequence=sequence,
            result_sequence=result_sequence,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "sub_run_id": self.sub_run_id,
            "parent_id": self.parent_id,
            "agent_id": self.agent_id,
            "agent_name": self.agent_name,
            "task": self.task,
            "in_turn": self.in_turn,
            "usage": self.usage,
            "stop_reason": self.stop_reason,
            "errors": list(self.errors),
            "blocks": [block.to_dict() for block in self.blocks],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SubRunState:
        return cls(
            sub_run_id=data["sub_run_id"],
            parent_id=data["parent_id"],
            agent_id=data["agent_id"],
            agent_name=data["agent_name"],
            task=data.get("task"),
            in_turn=data.get("in_turn", False),
            usage=data.get("usage"),
            stop_reason=data.get("stop_reason"),
            errors=tuple(dict(item) for item in data.get("errors", ())),
            blocks=tuple(Block.from_dict(item) for item in data.get("blocks", ())),
        )


@dataclass(frozen=True)
class TurnState:
    """折叠已序列化的事件，保留线路格式中的字符串标识。"""

    turn_id: str | None = None
    session_id: str | None = None
    status: str | None = None
    cancelled: bool = False
    attempt: int = 0
    execution_start_offset: int = 0
    run_end: dict[str, Any] | None = None
    last_offset: int = 0
    truncated: bool = False
    session: dict[str, Any] | None = None
    application_development_ready: dict[str, Any] | None = None
    application_ui_command: dict[str, Any] | None = None
    tasks: list[dict[str, Any]] | None = None
    interaction: dict[str, Any] | None = None
    workflow: tuple[dict[str, Any], ...] = ()
    collaboration: dict[str, Any] | None = None
    errors: tuple[dict[str, Any], ...] = ()
    main: MainState = field(default_factory=MainState)
    sub_runs: tuple[SubRunState, ...] = ()
    inputs: tuple[dict[str, Any], ...] = ()
    context_usage: dict[str, Any] | None = None
    context_usage_sequence: int | None = None

    @property
    def ended(self) -> bool:
        """最近一次执行是否已写入 run_end。"""
        return self.run_end is not None

    def to_dict(self) -> dict[str, Any]:
        return {
            "turn_id": self.turn_id,
            "session_id": self.session_id,
            "status": self.status,
            "cancelled": self.cancelled,
            "attempt": self.attempt,
            "execution_start_offset": self.execution_start_offset,
            "run_end": self.run_end,
            "last_offset": self.last_offset,
            "truncated": self.truncated,
            "session": self.session,
            "application_development_ready": self.application_development_ready,
            "application_ui_command": self.application_ui_command,
            "tasks": self.tasks,
            "interaction": self.interaction,
            "workflow": list(self.workflow),
            "collaboration": self.collaboration,
            "errors": list(self.errors),
            "main": self.main.to_dict(),
            "sub_runs": [run.to_dict() for run in self.sub_runs],
            "inputs": list(self.inputs),
            "context_usage": self.context_usage,
            "context_usage_sequence": self.context_usage_sequence,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TurnState:
        main = data.get("main")
        return cls(
            turn_id=data.get("turn_id"),
            session_id=data.get("session_id"),
            status=data.get("status"),
            cancelled=data.get("cancelled", False),
            attempt=data.get("attempt", 0),
            execution_start_offset=data.get("execution_start_offset", 0),
            run_end=data.get("run_end"),
            last_offset=data.get("last_offset", 0),
            truncated=data.get("truncated", False),
            session=data.get("session"),
            application_development_ready=data.get("application_development_ready"),
            application_ui_command=data.get("application_ui_command"),
            tasks=data.get("tasks"),
            interaction=data.get("interaction"),
            workflow=tuple(dict(item) for item in data.get("workflow", ())),
            collaboration=data.get("collaboration"),
            errors=tuple(dict(item) for item in data.get("errors", ())),
            main=MainState.from_dict(main) if main is not None else MainState(),
            sub_runs=tuple(SubRunState.from_dict(item) for item in data.get("sub_runs", ())),
            inputs=tuple(dict(item) for item in data.get("inputs", ())),
            context_usage=restore_context_window(data.get("context_usage")),
            context_usage_sequence=data.get("context_usage_sequence"),
        )


def fold(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    """把一个事件折叠进状态,返回新状态;未知类型只推进 last_offset。"""
    sequence = event.get("sequence")
    if isinstance(sequence, int):
        if sequence <= state.last_offset:
            return state
        # 从空状态开始却不是 offset 1,说明 Stream 头部已过期或被裁剪。
        truncated = state.truncated or (state.last_offset == 0 and sequence > 1)
        state = replace(state, last_offset=sequence, truncated=truncated)
    handler = _HANDLERS.get(str(event.get("type")))
    if handler is None:
        return state
    return handler(state, event)


def fold_all(state: TurnState, events: Iterable[Mapping[str, Any]]) -> TurnState:
    for event in events:
        state = fold(state, event)
    return state


def restore(
    projection: Mapping[str, Any] | None,
    events: Iterable[Mapping[str, Any]],
) -> TurnState:
    """从 projection(可缺失)与 Stream 现存事件重建状态。"""
    base = TurnState.from_dict(projection) if projection else TurnState()
    return fold_all(base, events)


def snapshot_frame(turn_id: str, state: TurnState) -> dict[str, Any]:
    """run_snapshot 帧;sequence 即快照已覆盖到的 offset。"""
    return {
        "type": "run_snapshot",
        "turn_id": turn_id,
        "state": state.to_dict(),
        "sequence": state.last_offset,
    }


# ---- turn 级事件 ----


def _on_run_started(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    # 新执行开始即说明上一项交互已答复;仍未答复时恢复执行会重新发 interaction_request。
    return replace(
        state,
        turn_id=event.get("turn_id", state.turn_id),
        session_id=event.get("session_id", state.session_id),
        status="running",
        cancelled=False,
        attempt=state.attempt + 1,
        run_end=None,
        application_ui_command=None,
        interaction=None,
        execution_start_offset=event.get("sequence", state.last_offset),
    )


def _on_run_resumed(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    """续跑:丢弃落库水位之后、本次执行开始之前的块与工具结果(上一次尝试没落库的部分,续跑会重新产出)。

    主线按回合的 watermark 丢弃;子运行按 sub_run_watermarks 里自己的水位,没有时按回合的 watermark。
    丢完之后所有子运行收口:上一次执行里没结束的子运行不会再发帧,续跑重跑的是新的子运行;项本身保留。
    """
    watermark = event.get("watermark")
    if not isinstance(watermark, int):
        return state
    lanes = event.get("sub_run_watermarks")
    if not isinstance(lanes, Mapping):
        lanes = {}
    start = state.execution_start_offset
    sub_runs = tuple(
        _close(_drop_after(run, _sub_run_watermark(run, lanes, watermark), start))
        for run in state.sub_runs
    )
    if _stale(state.context_usage_sequence, watermark, start):
        state = replace(state, context_usage=None, context_usage_sequence=None)
    attempt = event.get("attempt")
    return replace(
        state,
        attempt=max(state.attempt, attempt) if isinstance(attempt, int) else state.attempt,
        main=_drop_after(state.main, watermark, start),
        sub_runs=sub_runs,
    )


def _sub_run_watermark(run: SubRunState, lanes: Mapping[str, Any], default: int) -> int:
    """子运行自己的落库水位:按 sub_run_id 查 sub_run_watermarks,没有或取值无效时用回合的水位。"""
    value = lanes.get(run.sub_run_id)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return default


def _stale(sequence: int | None, watermark: int, start: int) -> bool:
    return sequence is not None and watermark < sequence < start


def _drop_after[L: _Lane](lane: L, watermark: int, start: int) -> L:
    blocks: list[Block] = []
    for block in lane.blocks:
        if _stale(block.sequence, watermark, start):
            continue
        if _stale(block.result_sequence, watermark, start):
            block = replace(block, result=None, result_sequence=None)
        blocks.append(block)
    return replace(lane, blocks=tuple(blocks))


def _on_model_attempt_discarded(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    """撤回主线未落库的生成片段，保留同一执行中的子运行和其他事件。"""
    watermark = event.get("watermark")
    sequence = event.get("sequence")
    if type(watermark) is not int or type(sequence) is not int:
        return state
    if _stale(state.context_usage_sequence, watermark, sequence):
        state = replace(state, context_usage=None, context_usage_sequence=None)
    return replace(state, main=_drop_after(state.main, watermark, sequence))


def _close(run: SubRunState) -> SubRunState:
    """收口:只把 in_turn 置为 false,usage、stop_reason 与块保持原样。"""
    if not run.in_turn:
        return run
    return replace(run, in_turn=False)


def _on_run_end(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    status = event.get("status")
    # 只有挂起等待交互时保留待处理交互;其余结束状态(含交互被取消)一律清空。
    if status == "awaiting_interaction":
        interaction = state.interaction
    else:
        interaction = None
    collaboration = state.collaboration
    if (
        collaboration and collaboration.get("phase") != "blocked"
        and status in ("interrupted", "failed", "needs_attention")
    ):
        members = []
        for member in collaboration.get("members", ()):
            if member.get("status") in ("running", "pending"):
                member = {**member, "status": "interrupted"}
            members.append(member)
        note = "已停止协作" if status == "interrupted" else "本轮未正常完成"
        collaboration = {**collaboration, "phase": "blocked", "note": note, "members": members}
    # 取消、失租、进程中断时子运行不发终止帧,执行结束即收口;主线不动。
    return replace(
        state,
        turn_id=event.get("turn_id", state.turn_id),
        status=status,
        cancelled=bool(event.get("cancelled")),
        run_end=dict(event),
        collaboration=collaboration,
        application_ui_command=None,
        interaction=interaction,
        sub_runs=tuple(_close(run) for run in state.sub_runs),
    )


def _on_session_ready(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    data = dict(event.get("data") or {})
    return replace(state, session=data, session_id=data.get("session_id", state.session_id))


def _on_application_event(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    data = dict(event.get("data") or {})
    if event["type"] == "application_ui_command":
        return replace(state, application_ui_command=data)
    return replace(state, application_development_ready=data)


def _on_task_snapshot(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    # 全量替换语义:直接用最新快照覆盖,不与旧任务合并。
    data = event.get("data") or {}
    tasks = data.get("tasks") or []
    return replace(state, tasks=list(tasks))


def _on_interaction(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    return replace(state, interaction=dict(event.get("interaction") or {}))


def _on_input_claimed(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    # 认领随消息落库,sequence 不大于落库水位,run_resumed 不丢弃它。
    data = event.get("data") or {}
    input_ids = list(data.get("input_ids") or [])
    # 带客户端发言ID之前写下的事件没有这个字段，按「没有提供」补齐，保持与 input_ids 平行。
    client_input_ids = list(data.get("client_input_ids") or [None] * len(input_ids))
    item = {
        "message_id": data.get("message_id"),
        "input_ids": input_ids,
        "client_input_ids": client_input_ids,
        "sequence": event.get("sequence"),
    }
    return replace(state, inputs=(*state.inputs, item))


def _progress_key(progress: Mapping[str, Any]) -> tuple[Any, ...]:
    # 成员节点按 member_id(成员卡的父键)去重;routing 的 running 不带 agent_id、done 带被选成员,
    # 故非 member 阶段只按 phase 去重。
    if progress.get("phase") == "member":
        return ("member", progress.get("member_id"))
    return (progress.get("phase"),)


def _on_collaboration(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    data = event.get("data")
    if not isinstance(data, dict):
        return state
    return replace(state, collaboration=dict(data))


def _on_workflow_progress(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    progress = dict(event.get("progress") or {})
    key = _progress_key(progress)
    nodes = list(state.workflow)
    for position, node in enumerate(nodes):
        if _progress_key(node) == key:
            # 已有节点:新字段覆盖旧字段,位置不变。
            nodes[position] = {**node, **progress}
            return replace(state, workflow=tuple(nodes))
    nodes.append(progress)
    return replace(state, workflow=tuple(nodes))


def _error_item(event: Mapping[str, Any]) -> dict[str, Any]:
    return {"error": event.get("error"), "sequence": event.get("sequence")}


# ---- 块级事件:主线与子运行共用,作用对象是一条 lane ----


def _set_block[L: _Lane](lane: L, position: int, block: Block) -> L:
    blocks = list(lane.blocks)
    blocks[position] = block
    return replace(lane, blocks=tuple(blocks))


def _append_block[L: _Lane](lane: L, block: Block) -> L:
    return replace(lane, blocks=(*lane.blocks, block))


def _block_index(event: Mapping[str, Any]) -> int:
    block = event.get("block") or {}
    return int(block.get("index", 0))


def _sequence(event: Mapping[str, Any]) -> int | None:
    sequence = event.get("sequence")
    return sequence if isinstance(sequence, int) else None


def _block_start[L: _Lane](lane: L, event: Mapping[str, Any]) -> L:
    block_info = event.get("block") or {}
    kind = str(block_info.get("block_type") or "text")
    block = lane.new_block(_block_index(event), kind, sequence=_sequence(event))
    return _append_block(lane, block)


def _delta[L: _Lane](lane: L, event: Mapping[str, Any], *, kind: str) -> L:
    index = _block_index(event)
    text = str(event.get("text") or "")
    position = lane.find_block(index)
    if position is None:
        # 缺 block_start(头部被裁剪)时补建块,不丢正文。
        block = lane.new_block(index, kind, text=text, sequence=_sequence(event))
        return _append_block(lane, block)
    block = lane.blocks[position]
    return _set_block(lane, position, replace(block, text=block.text + text))


def _block_stop[L: _Lane](lane: L, event: Mapping[str, Any]) -> L:
    position = lane.find_block(_block_index(event))
    if position is None:
        return lane
    return _set_block(lane, position, replace(lane.blocks[position], closed=True))


def _tool_use[L: _Lane](lane: L, event: Mapping[str, Any]) -> L:
    index = _block_index(event)
    tool = dict(event.get("tool") or {})
    position = lane.find_block(index)
    if position is None:
        block = lane.new_block(index, "tool_use", tool=tool, sequence=_sequence(event))
        return _append_block(lane, block)
    return _set_block(lane, position, replace(lane.blocks[position], kind="tool_use", tool=tool))


def _tool_result[L: _Lane](lane: L, event: Mapping[str, Any]) -> L:
    result = dict(event.get("tool") or {})
    sequence = _sequence(event)
    # 只在本 lane 内按工具 ID 回溯;主线交互恢复后 tool_result 可能落在后续 segment,故不限 segment。
    for position in reversed(range(len(lane.blocks))):
        block = lane.blocks[position]
        if block.tool is not None and block.tool.get("id") == result.get("id"):
            block = replace(block, result=result, result_sequence=sequence)
            return _set_block(lane, position, block)
    # 找不到对应 tool_use(如头部被裁剪)时补建一个已关闭的孤儿块承载结果。
    orphan = lane.new_block(
        -1,
        "tool_use",
        closed=True,
        tool={"id": result.get("id"), "name": result.get("name")},
        result=result,
        sequence=sequence,
        result_sequence=sequence,
    )
    return _append_block(lane, orphan)


_BLOCK_HANDLERS: dict[str, Callable[[Any, Mapping[str, Any]], Any]] = {
    "block_start": _block_start,
    "text_delta": partial(_delta, kind="text"),
    "thinking_delta": partial(_delta, kind="thinking"),
    "block_stop": _block_stop,
    "tool_use": _tool_use,
    "tool_result": _tool_result,
}


# ---- 主线事件 ----


def _on_main_turn_start(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    main = replace(
        state.main,
        segment=state.main.segment + 1,
        in_turn=True,
        usage=None,
        stop_reason=None,
    )
    return replace(state, main=main)


def _on_main_turn_end(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    main = replace(
        state.main,
        in_turn=False,
        usage=event.get("usage"),
        stop_reason=event.get("stop_reason"),
    )
    return replace(state, main=main)


def _on_context_usage(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    window = restore_context_window(event.get("context_window"))
    if window is None:
        return state
    return replace(state, context_usage=window, context_usage_sequence=_sequence(event))


def _on_main_error(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    return replace(state, errors=(*state.errors, _error_item(event)))


def _main_block_handler(
    handle: Callable[[MainState, Mapping[str, Any]], MainState],
) -> Callable[[TurnState, Mapping[str, Any]], TurnState]:
    def on_event(state: TurnState, event: Mapping[str, Any]) -> TurnState:
        if (
            state.application_ui_command is not None
            and event.get("type") == "tool_result"
            and (event.get("tool") or {}).get("name") == "application_ui_command"
        ):
            state = replace(state, application_ui_command=None)
        return replace(state, main=handle(state.main, event))

    return on_event


# ---- 子运行事件(subagent_event,按 sub_type 分派) ----


def _on_sub_turn_start(run: SubRunState, event: Mapping[str, Any]) -> SubRunState:
    return replace(run, in_turn=True, task=event.get("task"))


def _on_sub_turn_end(run: SubRunState, event: Mapping[str, Any]) -> SubRunState:
    return replace(
        run,
        in_turn=False,
        usage=event.get("usage"),
        stop_reason=event.get("stop_reason"),
    )


def _on_sub_error(run: SubRunState, event: Mapping[str, Any]) -> SubRunState:
    # 子运行的 error 恒为终止错误(构造期保证),记下即收口。
    return replace(run, in_turn=False, errors=(*run.errors, _error_item(event)))


_SUB_HANDLERS: dict[str, Callable[[SubRunState, Mapping[str, Any]], SubRunState]] = {
    "turn_start": _on_sub_turn_start,
    "turn_end": _on_sub_turn_end,
    "error": _on_sub_error,
    **_BLOCK_HANDLERS,
}


def _on_subagent_event(state: TurnState, event: Mapping[str, Any]) -> TurnState:
    """按 sub_run_id 找到子运行并按 sub_type 更新;首次出现的子运行按外层字段建项,追加到末尾。"""
    handle = _SUB_HANDLERS.get(str(event.get("sub_type")))
    if handle is None:
        return state
    sub_run_id = event.get("sub_run_id")
    runs = list(state.sub_runs)
    for position, run in enumerate(runs):
        if run.sub_run_id == sub_run_id:
            runs[position] = handle(run, event)
            return replace(state, sub_runs=tuple(runs))
    runs.append(handle(SubRunState.first_seen(event), event))
    return replace(state, sub_runs=tuple(runs))


_HANDLERS: dict[str, Callable[[TurnState, Mapping[str, Any]], TurnState]] = {
    "run_started": _on_run_started,
    "run_resumed": _on_run_resumed,
    MODEL_ATTEMPT_DISCARDED: _on_model_attempt_discarded,
    "run_end": _on_run_end,
    "session_ready": _on_session_ready,
    "application_development_ready": _on_application_event,
    "application_ui_command": _on_application_event,
    "task_snapshot": _on_task_snapshot,
    "input_claimed": _on_input_claimed,
    "interaction_request": _on_interaction,
    "workflow_progress": _on_workflow_progress,
    "collaboration_progress": _on_collaboration,
    "turn_start": _on_main_turn_start,
    "turn_end": _on_main_turn_end,
    "context_usage": _on_context_usage,
    "error": _on_main_error,
    **{name: _main_block_handler(handle) for name, handle in _BLOCK_HANDLERS.items()},
    SUBAGENT_EVENT_TYPE: _on_subagent_event,
}
