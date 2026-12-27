"""将前端检查和构建命令输出转换为可供 Agent 使用的诊断信息。"""

from __future__ import annotations

import re
from typing import Literal
from urllib.parse import unquote

from pydantic import BaseModel, ConfigDict

_ANSI_ESCAPE = re.compile(r"\x1b(?:\][^\x07\x1b]*(?:\x07|\x1b\\)|\[[0-?]*[ -/]*[@-~]|[@-_])")
_LOCATION = re.compile(
    r"""(?<![^\s('"\[])"""
    r"""(?P<path>(?:file://)?[^\s():'"]+?\."""
    r"(?:tsx?|jsx?|mjs|cjs|json|css|scss|html|vue|svelte))"
    r"(?::(?P<line>[0-9]{1,9}):(?P<column>[0-9]{1,9})|\s*\((?P<paren_line>[0-9]{1,9})[,:]"
    r"\s*(?P<paren_column>[0-9]{1,9})\))(?![0-9])",
    re.IGNORECASE,
)
_DIAGNOSTIC_CODE = re.compile(r"\b(?:TS[0-9]{3,5}|(?:VITE|ERR)_[A-Z0-9_]+)\b")
_BUNDLER_HEADER = re.compile(
    r"^\s*\[(?P<code>[A-Z][A-Z0-9_]{1,63}|[a-z][a-z0-9-]*:[a-z0-9-]+)\]"
    r"\s+(?P<message>\S.*)$"
)
_ERROR_MARKER = re.compile(
    r"^\s*(?:✘\s*)?(?:\[ERROR\]|(?:Internal server )?error\s*:|[\w.]+Error:)",
    re.IGNORECASE,
)
_BUILD_SUMMARY = re.compile(
    r"^\s*(?:Error:\s*)?(?:error during build:|Build failed(?: with [0-9]+ errors?)?)",
    re.IGNORECASE,
)
_TERMINAL_SUMMARY = re.compile(
    r"^\s*error:\s*(?:type checking failed|build failed|install(?:ation)? failed)\.?\s*$",
    re.IGNORECASE,
)
_ROLLUP_POSITION = re.compile(r"^\s*file:\s*", re.IGNORECASE)
_SOURCE_LINE = re.compile(r"^\s*[0-9]+\s*[:|│]\s?(.*)$")
_URL_CREDENTIAL = re.compile(r"(https?://)[^\s/'\"<>@]+@", re.IGNORECASE)
_SECRET_FIELD = re.compile(
    r"((?:[\w-]*token|[\w-]*password|[\w-]*secret|[\w-]*api[_-]?key)\s*[:=]\s*)"
    r"(?:\"[^\"]*\"|'[^']*'|[^\s&,;<>]+)",
    re.IGNORECASE,
)

_MAX_OUTPUT_CHARS = 128_000
_MAX_DIAGNOSTICS = 20
_MAX_MESSAGE_CHARS = 2_000
_MAX_EXCERPT_CHARS = 1_000


class ApplicationBuildDiagnostic(BaseModel):
    """构建失败的有界诊断，可直接用于 API 或 JSONB 序列化。"""

    model_config = ConfigDict(frozen=True)

    severity: Literal["error", "warning"] = "error"
    phase: str | None = None
    stream: Literal["stdout", "stderr"]
    message: str
    path: str | None = None
    line: int | None = None
    column: int | None = None
    code: str | None = None
    excerpt: str | None = None


def parse_build_diagnostics(
    phase: str | None,
    error_code: str,
    stdout: str,
    stderr: str,
    *,
    message: str | None = None,
) -> list[ApplicationBuildDiagnostic]:
    """提取编译器文件定位和错误消息，无法识别时保留一条有界原始摘要。"""
    diagnostics: list[ApplicationBuildDiagnostic] = []
    seen: set[tuple[str | None, int | None, int | None, str | None, str]] = set()

    streams: tuple[tuple[Literal["stderr", "stdout"], list[str]], ...] = (
        ("stderr", _clean_lines(stderr)),
        ("stdout", _clean_lines(stdout)),
    )
    for stream_name, lines in streams:
        for line_index, line in enumerate(lines):
            if (
                _BUILD_SUMMARY.match(line)
                or _TERMINAL_SUMMARY.match(line)
                or _SOURCE_LINE.match(line)
            ):
                continue
            code_match = _DIAGNOSTIC_CODE.search(line)
            bundler_match = _BUNDLER_HEADER.match(line)
            stripped = line.lstrip()
            location_match = _LOCATION.match(stripped)
            has_inline_message = location_match is not None and bool(
                stripped[location_match.end() :].strip(" :")
            )
            if (
                code_match is None
                and bundler_match is None
                and _ERROR_MARKER.match(line) is None
                and not has_inline_message
            ):
                continue

            path, source_line, column, location_index = _find_location(lines, line_index)
            if bundler_match is not None and bundler_match["code"] != "ERROR":
                code = bundler_match["code"]
                detail = bundler_match["message"]
            else:
                code = code_match.group() if code_match is not None else None
                detail = _error_message(line, code)
            if not detail:
                detail = _nearby_message(lines, line_index, location_index)
            if not detail:
                detail = message or error_code

            excerpt = _excerpt(lines, location_index)
            signature = (path, source_line, column, code, detail)
            if signature in seen:
                continue
            seen.add(signature)

            diagnostics.append(
                ApplicationBuildDiagnostic(
                    phase=phase,
                    stream=stream_name,
                    message=detail[:_MAX_MESSAGE_CHARS],
                    path=path,
                    line=source_line,
                    column=column,
                    code=code,
                    excerpt=excerpt[:_MAX_EXCERPT_CHARS] or None,
                )
            )
            if len(diagnostics) >= _MAX_DIAGNOSTICS:
                return diagnostics

    if diagnostics:
        return diagnostics

    for stream_name, lines in streams:
        meaningful = [
            line.strip()
            for line in lines
            if line.strip()
            and not _BUILD_SUMMARY.match(line)
            and not _TERMINAL_SUMMARY.match(line)
        ]
        if meaningful:
            return [
                ApplicationBuildDiagnostic(
                    phase=phase,
                    stream=stream_name,
                    message="\n".join(meaningful[-3:])[:_MAX_MESSAGE_CHARS],
                )
            ]
    return [
        ApplicationBuildDiagnostic(
            phase=phase, stream="stderr", message=(message or error_code)[:_MAX_MESSAGE_CHARS]
        )
    ]


def _clean_lines(output: str) -> list[str]:
    bounded = output[-_MAX_OUTPUT_CHARS:]
    lines = []
    for line in bounded.splitlines():
        line = _ANSI_ESCAPE.sub("", line).replace("\0", "").replace("\x1b", "")
        line = _URL_CREDENTIAL.sub(r"\1[已隐藏]@", line)
        line = _SECRET_FIELD.sub(r"\1[已隐藏]", line)
        lines.append(line.rstrip()[:_MAX_MESSAGE_CHARS])
    return lines


def _find_location(
    lines: list[str], line_index: int
) -> tuple[str | None, int | None, int | None, int | None]:
    for candidate_index in range(line_index, min(line_index + 10, len(lines))):
        if candidate_index > line_index and _is_error_header(lines[candidate_index]):
            break
        candidate = _ROLLUP_POSITION.sub("", lines[candidate_index])
        match = _LOCATION.search(candidate)
        if match is None:
            continue
        line_value = match.group("line") or match.group("paren_line")
        column_value = match.group("column") or match.group("paren_column")
        path = _application_relative_path(match.group("path"))
        if path is not None:
            return path, int(line_value), int(column_value), candidate_index
    return None, None, None, None


def _is_error_header(line: str) -> bool:
    return any(
        (
            _DIAGNOSTIC_CODE.search(line),
            _BUNDLER_HEADER.match(line),
            _ERROR_MARKER.match(line),
        )
    )


def _application_relative_path(path: str) -> str | None:
    file_url_prefix = "file://"
    if path.lower().startswith(file_url_prefix):
        # 编译器只需提供本地文件位置，带主机名、查询或片段的 URL 无法映射到应用源码。
        path = path[len(file_url_prefix) :]
        if not path.startswith("/") or "?" in path or "#" in path:
            return None
    normalized = unquote(path)

    if normalized.startswith("/"):
        application_roots = (
            "/workspace/application/",
            "/private/workspace/application/",
        )
        for root in application_roots:
            if normalized.startswith(root):
                normalized = normalized.removeprefix(root)
                break
        else:
            return None
    else:
        normalized = normalized.removeprefix("./")

    if len(normalized) > 512 or any(char in normalized for char in "\\:\x00"):
        return None
    if any(part in {"", ".", "..", ".git", "node_modules"} for part in normalized.split("/")):
        return None
    return normalized


def _error_message(line: str, code: str | None) -> str:
    message = line.strip()
    location_match = _LOCATION.search(message)
    if location_match is not None:
        message = f"{message[:location_match.start()]} {message[location_match.end():]}".strip()

    if code is not None:
        code_match = re.search(rf"\b{re.escape(code)}\b", message)
        if code_match is not None:
            message = message[code_match.end() :].lstrip("] \t")

    message = re.sub(r"^\s*✘\s*", "", message)
    message = re.sub(r"^\s*\[(?:ERROR)\]\s*:?\s*", "", message, flags=re.IGNORECASE)
    message = re.sub(
        r"^\s*(?:Internal server |[\w.]+)?error\s*:\s*", "", message, flags=re.IGNORECASE
    )
    message = re.sub(r"^\s*[-:|]+\s*", "", message)
    return message.strip()


def _nearby_message(lines: list[str], line_index: int, location_index: int | None) -> str:
    stop = min(line_index + 5, len(lines))
    if location_index is not None:
        stop = min(stop, location_index)
    for candidate in lines[line_index + 1 : stop]:
        if _is_error_header(candidate):
            break
        cleaned = candidate.strip(" \t-:|")
        if cleaned and not _LOCATION.search(candidate):
            return cleaned
    return ""


def _excerpt(lines: list[str], location_index: int | None) -> str:
    if location_index is None:
        return ""
    for candidate in lines[location_index + 1 : location_index + 7]:
        match = _SOURCE_LINE.match(candidate)
        if match is None:
            if candidate.strip() and not candidate.lstrip().startswith(("|", "│")):
                break
            continue
        source = match.group(1).strip()
        if source and not re.fullmatch(r"[\^~\s]+", source):
            return source
    return ""
