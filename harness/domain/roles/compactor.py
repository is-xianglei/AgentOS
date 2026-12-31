"""压缩角色：L1 微压缩旧工具结果，以及 L2 让模型总结整段历史的 Context。

两级都只处理中立消息。L2 跳过思考块和工具审计字段，保留工具调用关联和附件引用。
是否触发、调哪个模型、快照写到哪里由应用层 harness/app/compaction.py 编排。
"""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from harness.domain.context import Context, estimate_context_input, messages_from_rows
from harness.domain.messages import (
    ArtifactReference,
    AssistantMessage,
    ThinkingBlock,
    ToolResult,
    UserMessage,
)
from harness.domain.prompts.compaction import (
    COMPACT_INSTRUCTION,
    COMPRESSED_PREFIX,
    PREVIOUS_TOOL_PLACEHOLDER,
    RECEIPT_EXCERPT,
    REPEATED_PREVIEW,
    TOOL_OUTPUT_GAP,
)

# L1 保留的参考资料工具：这类工具的输出一旦被替换，模型只能重读文件，反而更费 token。
_PRESERVE_TOOL_NAMES: frozenset[str] = frozenset({"Read", "read_artifact"})

# 人工答复和审批可能附带大段预览或计划。回执中的版本及状态比日志、路径清单更重要。
_DECISION_TOOLS = frozenset({"AskUserQuestion", "EnterPlanMode", "ExitPlanMode"})
_RECEIPT_TOOLS = frozenset({
    "Agent",
    "application_create",
    "application_develop",
    "application_describe_draft",
    "application_save_draft",
    "application_wait_for_build",
    "application_runtime_run_action",
    "application_ui_command",
    "apply_mapping_patch",
    "preview_data_mappings",
    "apply_data_mappings",
    "run_mapping_trial",
    "upsert_elements",
    "remove_elements",
    "raise_questions",
    "resolve_questions",
    "generate_document",
    "generate_draft",
    "apply_draft",
    "OntologyRunAction",
    "OntologySemanticWrite",
    "OntologySentinel",
})
_EXCERPT_LIMIT = 2048

# L1 跳过的最近工具结果条数。
_MICRO_KEEP_RECENT = 3

# L1 跳过的工具结果长度阈值，过短压缩收益太小。
_MICRO_MIN_LEN = 500


def _omit_repeated_previews(output: str, arguments: dict[str, Any]) -> str:
    """只去掉与选项逐字相同的预览，避免多题答复中间的选择和备注被挤掉。"""
    previews = set()
    for question in arguments.get("questions") or []:
        if not isinstance(question, dict):
            continue
        for option in question.get("options") or []:
            if not isinstance(option, dict):
                continue
            preview = option.get("preview")
            if isinstance(preview, str) and len(preview) > len(REPEATED_PREVIEW):
                previews.add(preview)
    for preview in sorted(previews, key=len, reverse=True):
        output = output.replace(f"selected preview:\n{preview}", REPEATED_PREVIEW)
    return output


def _excerpt(output: str, *, receipt: bool) -> str:
    """长回执优先保留完整标量字段。其余长文本保留开头的决定和末尾的反馈。"""
    if len(output) <= _EXCERPT_LIMIT:
        return output
    if receipt:
        try:
            data = json.loads(output)
        except (ValueError, RecursionError):
            data = None
        if isinstance(data, dict):
            fields = {}
            for key, value in data.items():
                if isinstance(value, (dict, list)):
                    continue
                if isinstance(value, str) and len(value) > 256:
                    continue
                fields[key] = value
            if fields:
                excerpt = RECEIPT_EXCERPT + json.dumps(fields, ensure_ascii=False)
                if len(excerpt) <= _EXCERPT_LIMIT and len(excerpt.encode()) < len(output.encode()):
                    return excerpt
    # 按 JSON 转义后的标记长度保守预留，避免刚超上限的英文输出反而变长。
    size = (_EXCERPT_LIMIT - len(json.dumps(TOOL_OUTPUT_GAP))) // 2
    return output[:size] + TOOL_OUTPUT_GAP + output[-size:]


@dataclass(frozen=True)
class Compactor:
    """上下文压缩角色，不持有状态；同样的输入总是得到同样的输出。"""

    def estimate_tokens(self, messages: Sequence[dict[str, Any]]) -> int:
        """沿用主模型窗口的文本估算口径，压缩前后都包含附件标签。"""
        context = Context[None](instruction=None, messages=messages_from_rows(messages))
        breakdown, _ = estimate_context_input(context)
        return sum(tokens for _, tokens in breakdown)

    def micro_compact(self, messages: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        """L1：压缩最近 3 条以外的旧工具结果，返回新列表，不改写入参。

        工具结果是 role="tool" 的中立 dict，自带 tool_name，语义不随 provider 变：
        - 仅当工具结果超过 3 条时才动手，且跳过最近 3 条（保留近期上下文完整）；
        - Read、read_artifact 类参考资料原样保留；
        - 输出不是字符串或不超过 500 字符的不压（收益太小）；
        - 人工决定、失败原因和关键回执限长保留，其余旧结果只留占位符。
        """
        result = list(messages)
        tool_indexes = [
            index
            for index, message in enumerate(result)
            if isinstance(message, dict)
            and message.get("role") == "tool"
            and isinstance(message.get("content"), dict)
        ]
        if len(tool_indexes) <= _MICRO_KEEP_RECENT:
            return result
        for index in tool_indexes[:-_MICRO_KEEP_RECENT]:
            message = result[index]
            content = message["content"]
            output = content.get("output")
            if not isinstance(output, str) or len(output) <= _MICRO_MIN_LEN:
                continue
            tool_name = content.get("tool_name") or "tool"
            if tool_name in _PRESERVE_TOOL_NAMES:
                continue
            if (
                tool_name == "AskUserQuestion"
                and not content.get("is_error")
                and len(output) > _EXCERPT_LIMIT
            ):
                output = _omit_repeated_previews(output, content.get("input_args") or {})
            if tool_name in _DECISION_TOOLS or content.get("is_error"):
                compressed = _excerpt(output, receipt=False)
            elif tool_name in _RECEIPT_TOOLS:
                compressed = _excerpt(output, receipt=True)
            else:
                compressed = PREVIOUS_TOOL_PLACEHOLDER.format(tool_name=tool_name)
            # 只替换输出，键序与其余字段原样保留。
            result[index] = {**message, "content": {**content, "output": compressed}}
        return result

    def context(self, messages: Sequence[dict[str, Any]]) -> Context[None]:
        """L2：让模型总结整段历史，并附上历史中引用过的图片供模型识别。"""
        rows = []
        artifacts: list[ArtifactReference] = []
        seen_ids: set[UUID] = set()
        for message in messages:
            if message.get("role") == "tool":
                result = ToolResult.from_content(message["content"])
                message = {**message, "content": result.model_content()}
            elif message.get("role") == "assistant":
                # 摘要读取历史证据，不续接模型推理。原消息和正常回放中的签名均保持不变。
                assistant = AssistantMessage.from_content(message["content"])
                visible = [
                    block.to_dict() for block in assistant.blocks
                    if not isinstance(block, ThinkingBlock)
                ]
                if not visible:
                    continue
                message = {**message, "content": visible}
            rows.append(message)
            if message.get("role") != "user":
                continue
            user_message = UserMessage.from_content(message.get("content"))
            for artifact in user_message.artifacts:
                if artifact.artifact_id in seen_ids:
                    continue
                seen_ids.add(artifact.artifact_id)
                artifacts.append(artifact)
        history = json.dumps(rows, ensure_ascii=False, separators=(",", ":"))
        summary_message = UserMessage(text=history, artifacts=tuple(artifacts))
        return Context(instruction=COMPACT_INSTRUCTION, messages=(summary_message,))

    def summary_message(
        self, summary: str, artifacts: tuple[ArtifactReference, ...],
    ) -> UserMessage:
        """沿用摘要请求中已去重的附件，落库时 to_content 会移除临时字节。"""
        return UserMessage(text=f"{COMPRESSED_PREFIX}{summary}", artifacts=artifacts)
