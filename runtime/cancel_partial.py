"""取消收尾:从 turn 渲染状态还原主代理尚未落库的消息,供取消方与执行方在终态事务里补写。

执行体按步落库(assistant 消息、工具结果各在自己的工作单元里提交),每条消息记下写入时事件流已折叠到的
offset(落库水位,session_messages.stream_offset)。取消时在途的内容已 emit 到事件流、折叠进 TurnState,
本模块据此还原,终态脚本在锁内读水位、丢弃不大于水位的部分(已经落库),只补写在途的(§13.2)。规则:
- 只取最近一次 run_started 之后建块的主代理块,更早的块属于之前的执行;
- 某个 tool_result 的 sequence 早于后一个块的建块 sequence 时,后一个块属于下一次 LLM 调用,
  据此切分成多条 assistant 消息;每条消息带上它那次调用最早的建块 offset,与水位比较;
- tool_use 只保留已收到完整入参的块(半截流式的 tool_use 丢弃);没有结果的 tool_use
  补一条 is_error 的「已取消」结果,保证历史里 tool_use 与 tool_result 成对;
- thinking 一律不保存:事件流不携带签名,无签名的思考块对 Anthropic 无法回传;
- 既无文本也无 tool_use 的调用不产出消息。

同进程取消读执行方 RunStreamBus 的内存状态,跨进程取消读事件流快照,两条路径共用本函数。
"""

from __future__ import annotations

from typing import Any

from core.events import ActorRole
from core.run_state import ActorState, Block, TurnState
from harness.app.session_port import MessageDraft
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult
from harness.domain.prompts.runs import CANCELLED_TOOL_OUTPUT



def extract_unsaved_messages(state: TurnState) -> list[MessageDraft]:
    """返回主代理在最近一次执行中产出、但因取消回滚而未落库的消息,按原顺序排列。"""
    actor = _orchestrator(state)
    if actor is None:
        return []
    start = state.execution_start_offset
    # index 为 -1 的是找不到对应 tool_use 的孤立 tool_result 块，不属于本次 LLM 输出。
    blocks = [
        block
        for block in actor.blocks
        if block.sequence is not None and block.sequence > start and block.index >= 0
    ]
    drafts: list[MessageDraft] = []
    for round_blocks in _split_rounds(blocks):
        drafts.extend(_round_messages(round_blocks))
    return drafts


def _orchestrator(state: TurnState) -> ActorState | None:
    for actor in state.actors:
        if actor.actor.get("role") == ActorRole.ORCHESTRATOR.value:
            return actor
    return None


def _split_rounds(blocks: list[Block]) -> list[list[Block]]:
    """工具结果在整次 LLM 调用结束后才产出,故结果早于某块建块即说明该块属于下一次调用。"""
    rounds: list[list[Block]] = []
    current: list[Block] = []
    for block in blocks:
        if current and _has_result_before(current, block.sequence):
            rounds.append(current)
            current = []
        current.append(block)
    if current:
        rounds.append(current)
    return rounds


def _has_result_before(blocks: list[Block], sequence: int | None) -> bool:
    if sequence is None:
        return False
    return any(
        block.result_sequence is not None and block.result_sequence < sequence
        for block in blocks
    )


def _round_messages(blocks: list[Block]) -> list[MessageDraft]:
    """把一次 LLM 调用的块还原成一条 assistant 消息，后跟各工具调用的 tool 消息。"""
    text = "".join(block.text for block in blocks if block.kind == "text")
    # 只含空白的文本视同没有文本。
    if not text.strip():
        text = ""

    tool_blocks: list[tuple[Block, ToolCall]] = []
    for block in blocks:
        if block.kind != "tool_use":
            continue
        tool_call = _complete_tool_use(block)
        if tool_call is not None:
            tool_blocks.append((block, tool_call))

    if not text and not tool_blocks:
        return []

    # 一次调用最早的建块 offset:收尾脚本据此与落库水位比较,整次调用要么已落库、要么在途。
    offset = min(block.sequence for block in blocks if block.sequence is not None)
    tool_calls = [tool_call for _, tool_call in tool_blocks]
    content = AssistantMessage.from_turn(text, tool_calls).to_content()
    drafts = [MessageDraft("assistant", content, offset)]
    for block, tool_call in tool_blocks:
        result = _tool_result(tool_call, block.result)
        drafts.append(MessageDraft("tool", result.to_content(), offset))
    return drafts


def _complete_tool_use(block: Block) -> ToolCall | None:
    """tool_use 事件在入参完整后才发出;只见 block_start 的块没有可回放的调用。"""
    tool = block.tool or {}
    tool_id = tool.get("id")
    name = tool.get("name")
    if not isinstance(tool_id, str) or not tool_id:
        return None
    if not isinstance(name, str) or not name:
        return None

    raw_input = tool.get("input")
    if isinstance(raw_input, dict):
        tool_input = raw_input
    else:
        tool_input = {}
    return ToolCall(id=tool_id, tool_name=name, arguments=tool_input)


def _tool_result(tool_call: ToolCall, result: dict[str, Any] | None) -> ToolResult:
    if result is None:
        return ToolResult(
            tool_call_id=tool_call.id,
            tool_name=tool_call.tool_name,
            arguments=tool_call.arguments,
            content=CANCELLED_TOOL_OUTPUT,
            is_error=True,
        )
    return ToolResult(
        tool_call_id=tool_call.id,
        tool_name=tool_call.tool_name,
        arguments=tool_call.arguments,
        content=str(result.get("output") or ""),
        is_error=bool(result.get("is_error")),
    )
