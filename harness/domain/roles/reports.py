"""子代理报告的输出协议：verification 的 VERDICT 判定与命令证据、Plan 的「实施关键文件」清单。

协议锚点写在子代理提示词里（harness/domain/prompts/subagents.py），这里按同一份常量解析，
改动任何一边都要同步另一边。
"""

import re
from collections.abc import Iterator
from dataclasses import dataclass
from uuid import UUID

from harness.domain.messages import ToolResult
from harness.domain.prompts.sandbox import BACKGROUND_COMMAND_HEADER, SANDBOX_RESET_NOTICE
from harness.domain.prompts.subagents import (
    COMMAND_HEADING,
    OUTPUT_HEADING,
    PLAN_CRITICAL_FILES_HEADING,
    VERDICT_PREFIX,
    VERIFICATION_MISSING_PAIR,
    VERIFICATION_MISSING_VERDICT,
    VERIFICATION_NO_RECEIPT,
    VERIFICATION_PENDING,
    VERIFICATION_TERMINAL,
    VERIFICATION_UNMATCHED,
    VERIFICATION_UNSUCCESSFUL,
)
from harness.domain.sandbox import CommandState, CommandView, render_output, render_status

# VERDICT 锚点:必须独占一行。允许行首尾空白与可选加粗残留,但不接受行内混排,
# 否则「报告正文提到 VERDICT: PASS」会被误判为结论。
_VERDICT_RE = re.compile(
    rf"^\s*\**\s*{re.escape(VERDICT_PREFIX)}\s*(PASS|FAIL|PARTIAL)\s*\**\s*\.?\s*$",
)

_COMMAND_RE = re.compile(rf"\**\s*{re.escape(COMMAND_HEADING)}\s*[:：]\s*\**")
_OUTPUT_RE = re.compile(rf"\**\s*{re.escape(OUTPUT_HEADING)}\s*[:：]\s*\**")
_BACKTICK_RE = re.compile(r"`([^`]+)`")


def parse_verdict(report: str) -> str | None:
    """只认末尾独占一行的判定，忽略正文和命令输出里的示例。"""
    last_line = (report or "").rstrip().rsplit("\n", 1)[-1]
    match = _VERDICT_RE.fullmatch(last_line)
    return match.group(1) if match else None


@dataclass(frozen=True)
class VerificationReceipt:
    """同一子运行、同一工具调用 ID 下的 Bash 账本结果和沙箱命令。"""

    result: ToolResult
    command: CommandView | None
    cwd: str | None = None


def _next_heading(lines: Iterator[str]) -> str:
    for line in lines:
        if line.strip():
            return line.strip()
    return ""


def _read_block(lines: Iterator[str]) -> str:
    """保留围栏内的命令原文，包括多行脚本里的缩进与空行。"""
    opening = _next_heading(lines)
    if not opening.startswith("```") or "`" in opening[3:]:
        return ""
    content: list[str] = []
    for line in lines:
        if line.strip() == "```":
            return "\n".join(content)
        content.append(line)
    return ""


def _command_evidence(report: str) -> list[tuple[str, str]]:
    """按顺序核对命令与输出。任一项缺失、未闭合或为空，整份报告证据不足。"""
    lines = iter((report or "").splitlines())
    pairs = []
    for raw in lines:
        line = raw.strip()
        if line.startswith("```"):
            # 与检查无关的代码示例可能含有相同标题，不能充当独立证据。
            if not any(item.strip() == "```" for item in lines):
                return []
            continue
        if _OUTPUT_RE.fullmatch(line):
            return []
        if not _COMMAND_RE.fullmatch(line):
            continue
        command = _read_block(lines)
        if not command.strip() or not _OUTPUT_RE.fullmatch(_next_heading(lines)):
            return []
        output = _read_block(lines)
        if not output.strip():
            return []
        pairs.append((command, output))
    return pairs


def count_command_evidence(report: str) -> int:
    """只统计格式完整的证据组数，不能据此认定命令已执行。"""
    return len(_command_evidence(report))


def validate_verification_report(report: str) -> tuple[str, str | None]:
    """只检查格式，执行证据由 Agent 工具在正常返回和中断对账时另行核实。"""
    verdict = parse_verdict(report)
    if verdict is None:
        return "PARTIAL", VERIFICATION_MISSING_VERDICT
    if verdict == "PASS" and count_command_evidence(report) == 0:
        return "PARTIAL", VERIFICATION_MISSING_PAIR
    return verdict, None


def _verified_output(view: CommandView, content: str) -> str | None:
    """核实工具回执，保留仅在当时可见的日志路径。后台命令改取沙箱最终输出。"""
    content = content.removeprefix(f"{SANDBOX_RESET_NOTICE}\n")
    header = BACKGROUND_COMMAND_HEADER.format(command_id=view.command_id)
    if view.background and content.partition("\n")[0] == header:
        # 看护进程只更新沙箱终态，工具账本保留最初的转后台通知。
        return render_output(view)
    expected = render_output(view)
    if content == expected:
        return content
    if view.omitted_bytes <= 0:
        return None
    # 只允许省略说明附带动态日志路径，状态首行与两路输出均须一致。
    status, omission, body = expected.split("\n", 2)
    parts = content.split("\n", 2)
    if len(parts) != 3 or parts[0] != status or parts[2] != body:
        return None
    if parts[1].startswith(omission[:-1] + ",完整日志: ") and parts[1].endswith("]"):
        return content
    return None


def _matches_output(view: CommandView, actual_output: str, output: str) -> bool:
    """按顺序逐行核对原文节选。仅有退出状态或流标题不能代替已有的实际输出。"""
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    if not lines or lines[0] != render_status(view):
        return False
    if not view.stdout.strip() and not view.stderr.strip():
        return not view.omitted_bytes and lines[1:] in ([], ["(无输出)"])
    actual = iter(line.strip() for line in actual_output.splitlines()[1:])
    has_output = False
    for line in lines[1:]:
        if line not in actual:
            return False
        if line not in ("=== stdout ===", "=== stderr ===") and not line.startswith("[已省略"):
            has_output = True
    return has_output


def validate_verification_execution(
    report: str, receipts: tuple[VerificationReceipt, ...],
) -> tuple[str, str | None]:
    """只用本次子运行的回执认证 PASS。后台交接使用沙箱的 ID，不采用报告里的 ID。"""
    verdict, note = validate_verification_report(report)
    pending = []
    finished = []
    for receipt in receipts:
        view = receipt.command
        if view is None:
            continue
        if not view.state.terminal:
            pending.append(str(view.command_id))
        elif view.background:
            finished.append(f"{view.command_id} {render_status(view)}")
    if pending:
        if verdict == "PASS":
            verdict = "PARTIAL"
        note = VERIFICATION_PENDING.format(ids="、".join(pending))
    elif verdict == "PASS":
        verdict, note = _verify_pass(report, receipts)
    if finished and verdict != "PASS":
        handoff = VERIFICATION_TERMINAL.format(states="、".join(finished))
        note = f"{note.rstrip('。')}。{handoff}" if note else handoff
    return verdict, note


def _verify_pass(
    report: str, receipts: tuple[VerificationReceipt, ...],
) -> tuple[str, str | None]:
    """核对报告里的每一项检查，单条回执只能使用一次。"""
    if not receipts:
        return "PARTIAL", VERIFICATION_NO_RECEIPT

    available: dict[UUID, tuple[CommandView, str]] = {}
    successful = set()
    superseded = set()
    # 倒序只保留最近失败之后的成功回执。转后台的时间不能证明当时的命令已结束。
    for receipt in reversed(receipts):
        result, view = receipt.result, receipt.command
        if (
            result.is_error
            or result.tool_name != "Bash"
            or view is None
            or result.arguments.get("command") != view.command
        ):
            return "PARTIAL", VERIFICATION_NO_RECEIPT
        key = (view.command, receipt.cwd)
        if view.state is not CommandState.EXITED or view.exit_code != 0:
            if not view.background and view.state is not CommandState.LOST and key in successful:
                superseded.add(key)
                continue
            return "PARTIAL", VERIFICATION_UNSUCCESSFUL.format(
                command_id=view.command_id, status=render_status(view),
            )
        if key in superseded:
            continue
        actual_output = _verified_output(view, result.content)
        if actual_output is None:
            return "PARTIAL", VERIFICATION_NO_RECEIPT
        successful.add(key)
        available[view.command_id] = view, actual_output

    # 同一命令可执行多次，较短的摘录可能匹配多条回执。允许给先前的摘录重新分配回执。
    candidates: dict[int, list[UUID]] = {}
    assigned: dict[UUID, int] = {}

    def assign(check: int, visited: set[UUID]) -> bool:
        for command_id in candidates[check]:
            if command_id in visited:
                continue
            visited.add(command_id)
            previous = assigned.get(command_id)
            if previous is None or assign(previous, visited):
                assigned[command_id] = check
                return True
        return False

    for index, (command, output) in enumerate(_command_evidence(report), start=1):
        candidates[index] = []
        for command_id, (view, actual_output) in available.items():
            if command == view.command and _matches_output(view, actual_output, output):
                candidates[index].append(command_id)
        if not assign(index, set()):
            return "PARTIAL", VERIFICATION_UNMATCHED.format(index=index)
    return "PASS", None


def parse_plan_critical_files(report: str) -> list[str]:
    """解析 Plan 报告结尾的「实施关键文件」清单条目。"""
    index = (report or "").rfind(PLAN_CRITICAL_FILES_HEADING)
    if index < 0:
        return []
    tail = report[index + len(PLAN_CRITICAL_FILES_HEADING):]
    items: list[str] = []
    for line in tail.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("#"):
            break
        if stripped.startswith(("-", "*", "+")):
            path = _extract_path(stripped[1:].strip())
            if path:
                items.append(path)
    return items


def _extract_path(entry: str) -> str:
    """从清单条目里取出纯路径,便于调用方直接喂给 Read。

    条目形如 `` `path/to/file.py` — 说明``:优先取反引号内内容,
    否则退回首个空白分隔的片段并剥掉行尾标点。
    """
    quoted = _BACKTICK_RE.search(entry)
    if quoted is not None:
        return quoted.group(1).strip()
    words = entry.split()
    if not words:
        return ""
    # 半角与全角的冒号、逗号、分号都要剥:Plan 报告多为中文输出,全角分号与全角
    # 冒号/逗号同属清单行尾常见分隔符。句点只剥全角,半角 "." 可能属于路径本身。
    return words[0].rstrip(":,;：，；。").strip()
