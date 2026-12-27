"""根据本轮实际写入和后续验收回执，在结束前提醒主代理补充独立验收。"""

import json
from dataclasses import dataclass, replace
from typing import Any

from harness.domain.messages import AssistantMessage, ToolCall, ToolResult
from harness.domain.prompts.subagents import VERIFICATION_HINT
from harness.domain.roles.reports import validate_verification_report

# 写入工具可能以普通文本返回沙箱错误。只有成功回执才表示文件已改动。
_WRITE_RECEIPTS = {"Write": "已写入文件: ", "Edit": "已编辑文件: "}
FILE_COUNT_THRESHOLD = 3

BACKEND_PATH_HINTS: tuple[str, ...] = (
    "api/",
    "api.py",
    "service.py",
    "repository.py",
    "models.py",
    "schemas.py",
)
INFRA_PATH_HINTS: tuple[str, ...] = (
    "alembic/",
    "pyproject.toml",
    "uv.lock",
    "dockerfile",
    "docker-compose",
    ".github/workflows/",
    "database/",
)


@dataclass(frozen=True)
class TriggerAssessment:
    """记录触发理由和已确认变更的文件。是否提醒与验收是否通过相互独立。"""

    should_verify: bool
    changed_files: tuple[str, ...]
    reasons: tuple[str, ...]

    @property
    def reason_text(self) -> str:
        return "、".join(self.reasons)


def _valid_verification(output: str) -> bool:
    """核对 Agent 工具返回的结构化判定。明确的 FAIL、PARTIAL 也是验收结果。"""
    try:
        data = json.loads(output)
    except (ValueError, RecursionError):
        return False
    if not isinstance(data, dict) or data.get("agent") != "verification":
        return False
    report = data.get("report")
    if not isinstance(report, str) or data.get("error"):
        return False
    verdict, note = validate_verification_report(report)
    # 明确的 FAIL、PARTIAL 可以附带后台命令交接。被降级的 PASS 仍不算完成验收。
    if verdict == "PASS" and data.get("verdict_note"):
        return False
    return note is None and verdict == data.get("verdict")


def _turn_evidence(messages: list[dict[str, Any]]) -> tuple[list[str], int, bool]:
    """只认配对结果。最新写入即使仍是同一文件，也使之前的验收失效。"""
    pending: dict[str, ToolCall] = {}
    changed: list[str] = []
    last_write = -1
    reviewed = False
    for index, row in enumerate(messages):
        if row.get("role") == "assistant":
            for tool_call in AssistantMessage.from_content(row["content"]).tool_calls:
                pending[tool_call.id] = tool_call
            continue
        if row.get("role") != "tool":
            continue
        result = ToolResult.from_content(row["content"])
        call = pending.pop(result.tool_call_id, None)
        if call is None or call.tool_name != result.tool_name or result.is_error:
            continue
        # 工具结果记录审批后实际执行的参数，路径可能已由用户修正。
        if result.tool_name == "Agent":
            if result.arguments.get("agent_type") == "verification":
                reviewed = reviewed or _valid_verification(result.content)
            continue
        marker = _WRITE_RECEIPTS.get(result.tool_name)
        if marker is None or result.content.startswith("error:"):
            continue
        if not any(line.startswith(marker) for line in result.content.splitlines()):
            continue
        path = result.arguments.get("file_path")
        if not isinstance(path, str) or not path.strip():
            continue
        path = path.strip()
        if path not in changed:
            changed.append(path)
        last_write = index
        reviewed = False
    return changed, last_write, reviewed


def verification_already_ran(messages: list[dict[str, Any]] | None) -> bool:
    """本轮最近一次实际写入后是否收到有效验收报告。"""
    _, _, reviewed = _turn_evidence(messages or [])
    return reviewed


def assess(messages: list[dict[str, Any]] | None) -> TriggerAssessment:
    """每批实际变更至多提醒一次，避免工具不可用或用户限制验收时反复续跑。"""
    rows = messages or []
    changed, last_write, reviewed = _turn_evidence(rows)
    reasons = []
    if len(changed) >= FILE_COUNT_THRESHOLD:
        reasons.append(f"改动文件数 {len(changed)} 已达 {FILE_COUNT_THRESHOLD} 个阈值")
    paths = [path.lower() for path in changed]
    if any(hint in path for path in paths for hint in BACKEND_PATH_HINTS):
        reasons.append("包含后端或 API 变更")
    if any(hint in path for path in paths for hint in INFRA_PATH_HINTS):
        reasons.append("包含基础设施变更")

    assessment = TriggerAssessment(
        should_verify=bool(reasons) and not reviewed,
        changed_files=tuple(changed),
        reasons=tuple(reasons),
    )
    if assessment.should_verify:
        hint = compose_hint(assessment)
        for row in rows[last_write + 1:]:
            if row.get("role") == "user" and row.get("content") == hint:
                return replace(assessment, should_verify=False)
    return assessment


def compose_hint(assessment: TriggerAssessment) -> str:
    """使用 JSON 引用路径，防止路径中的换行被当作新的指令。"""
    files = json.dumps(assessment.changed_files, ensure_ascii=False)
    return VERIFICATION_HINT.format(reasons=assessment.reason_text, files=files)
