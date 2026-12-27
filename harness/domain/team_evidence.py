"""从工具回执和 Mailbox 原始交付核对本轮业务操作、构建、澄清、补丁和独立审查。"""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from harness.domain.messages import ToolResult


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """同一回执重复给出结论时，不能由 JSON 解码器静默选取最后一个。"""
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("回执包含重复字段")
    return fields


class ReviewReport(BaseModel):
    """审查员的正式回执。正文格式或结论不明确时不能当作审查通过。"""

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    verdict: Literal["passed", "needs_changes", "inconclusive"]
    evidence: str = Field(min_length=1)

    @classmethod
    def read(cls, report: str | None) -> ReviewReport | None:
        if not report:
            return None
        try:
            fields = json.loads(report, object_pairs_hook=_unique_fields)
            receipt = cls.model_validate(fields)
        except (ValueError, RecursionError):
            return None
        # JSON 转义可能在解析后引入空字符，无法写入协作快照的 JSONB 字段。
        if "\x00" in receipt.evidence:
            return None
        return receipt


class _Saved(BaseModel):
    status: str
    expected_edit_sequence: int
    build_id: UUID
    changed_paths: tuple[str, ...]
    deleted_paths: tuple[str, ...]


class _Build(BaseModel):
    status: str
    edit_sequence: int
    build_id: UUID


_BUSINESS_TOOLS = frozenset(
    {
        "application_runtime_run_action",
        "application_ui_command",
        "application_runtime_read",
        "OntologyRunAction",
        "OntologyQuery",
    }
)


class _ApplicationAction(BaseModel):
    log_id: UUID
    status: Literal["pending", "executing", "success", "failed", "rejected"]


class _OntologyAction(BaseModel):
    log_id: UUID
    status: Literal["validated", "pending", "success", "failed"]
    effects: list[dict[str, Any]]


class _Effect(BaseModel):
    type: Literal[
        "update_property", "create_object", "create_link", "delete_link", "notification", "webhook"
    ]
    status: Literal["applied", "delivered", "pending", "failed"]


class _PageCommand(BaseModel):
    page_instance_id: UUID
    state_version: int = Field(ge=0, le=2**53 - 1, strict=True)
    handled: bool = Field(strict=True)


class _QueryPage(BaseModel):
    total: int = Field(ge=0, strict=True)
    items: list[dict[str, Any]]
    page: int | None = Field(default=None, ge=1, strict=True)
    page_size: int | None = Field(default=None, ge=1, strict=True)


def _receipt_fields(result: ToolResult) -> dict[str, Any]:
    """只保留验收所需字段，避免业务正文、投递地址和错误详情进入验收请求。"""
    if result.is_error:
        return {"status": "tool_error"}
    data = json.loads(result.content, object_pairs_hook=_unique_fields)
    if not isinstance(data, dict):
        return {"status": "unknown"}
    if result.tool_name == "application_runtime_run_action":
        return _ApplicationAction.model_validate(data).model_dump(mode="json")
    if result.tool_name == "application_ui_command":
        return _PageCommand.model_validate(data).model_dump(mode="json")
    if result.tool_name == "OntologyRunAction":
        action = _OntologyAction.model_validate(data)
        summary = action.model_dump(mode="json", exclude={"effects"})
        # 校验、待审批和失败的日志也可能携带计划效果，不能当作已执行的效果。
        if action.status == "success":
            effects: dict[str, dict[str, int]] = {}
            for item in action.effects:
                effect = _Effect.model_validate(item)
                counts = effects.setdefault(effect.type, {})
                counts[effect.status] = counts.get(effect.status, 0) + 1
            summary["effects"] = effects
        return summary
    if "items" in data:
        page = _QueryPage.model_validate(data)
        summary = page.model_dump(exclude={"items"}, exclude_none=True)
        summary["returned"] = len(page.items)
        return summary
    if result.tool_name == "application_runtime_read":
        if isinstance(data.get("metrics"), list):
            return {"metric_count": len(data["metrics"])}
        if isinstance(data.get("id"), str) and isinstance(data.get("fields"), dict):
            return {"result": "detail"}
    elif isinstance(data.get("id"), str) and isinstance(data.get("links_truncated"), bool):
        return {"result": "detail", "links_truncated": data["links_truncated"]}
    return {"status": "unknown"}


@dataclass(frozen=True)
class TeamEvidence:
    saved: _Saved | None = None
    build_status: str | None = None
    clarification_id: str | None = None
    operations: tuple[str, ...] = ()
    clarification_pending: bool = False
    # 用于识别主线是否只调用了只读工具。工具正常返回时，业务仍可能待审批或失败。
    successful_tools: frozenset[str] = frozenset()

    @classmethod
    def from_rows(cls, rows: Sequence[dict[str, Any]]) -> TeamEvidence:
        """新保存覆盖上次构建。历史构建、其他应用和错误结果都不能作为本次成功依据。"""
        saved = None
        status = None
        clarification = None
        clarification_pending = False
        operations = []
        successful_tools = set()
        for row in rows:
            if row["role"] != "tool":
                continue
            result = ToolResult.from_content(row["content"])
            if result.tool_name == "AskUserQuestion":
                # “先讨论”也以错误回执交回主线。保留未确认状态，不能把错误文本当成授权。
                clarification = result.tool_call_id
                clarification_pending = result.is_error
                saved, status = None, None
                continue
            if not result.is_error:
                successful_tools.add(result.tool_name)
            if result.tool_name in _BUSINESS_TOOLS:
                try:
                    fields = _receipt_fields(result)
                except (ValueError, RecursionError):
                    fields = {"status": "unknown"}
                receipt_data = {"tool": result.tool_name, **fields}
                operations.append(json.dumps(receipt_data, ensure_ascii=False))
                continue
            if result.is_error:
                continue
            if result.tool_name == "application_save_draft":
                saved, status = None, None
                try:
                    receipt = _Saved.model_validate_json(result.content)
                except ValidationError:
                    continue
                if receipt.status != "saved":
                    continue
                saved = receipt
                status = "queued"
            elif result.tool_name == "application_wait_for_build":
                if not saved:
                    continue
                try:
                    build = _Build.model_validate_json(result.content)
                except ValidationError:
                    continue
                if (
                    build.build_id != saved.build_id
                    or build.edit_sequence != saved.expected_edit_sequence
                ):
                    continue
                status = build.status
            else:
                operations.append(result.tool_name)
        if saved:
            details = saved.model_dump(mode="json")
            details["build_status"] = status
            operations.append(json.dumps(details, ensure_ascii=False))
        return cls(
            saved=saved,
            build_status=status,
            clarification_id=clarification,
            operations=tuple(operations),
            clarification_pending=clarification_pending,
            successful_tools=frozenset(successful_tools),
        )


def has_code_patch(report: str | None) -> bool:
    """核对统一差异格式的文件头和变更行。业务主线仍需读取实际文件并按版本合并。"""
    if not report:
        return False
    # 只检查成对围栏内的 diff，文件头与变更行必须在同一代码块里。
    for block in report.split("```")[1:-1:2]:
        language, _, body = block.partition("\n")
        if language.strip().casefold() != "diff":
            continue
        old_path = False
        new_path = False
        for line in body.splitlines():
            if line.startswith("--- "):
                old_path = bool(line[4:].strip())
                new_path = False
            elif line.startswith("+++ "):
                new_path = old_path and bool(line[4:].strip())
            elif new_path and line.startswith(("+", "-")) and line[1:].strip():
                return True
    return False
