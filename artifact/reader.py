from __future__ import annotations

import io
import re
from dataclasses import dataclass

from markitdown import MarkItDown, StreamInfo

_SHEET_HEADING = re.compile(r"^## (.+)$", re.MULTILINE)
_SLIDE_MARKER = re.compile(r"^<!-- Slide number: (\d+) -->$", re.MULTILINE)


@dataclass(frozen=True)
class ParsedArtifact:
    markdown: str
    extension: str
    sheets: tuple[str, ...] = ()
    slides: tuple[int, ...] = ()


class MarkItDownArtifactReader:
    """用 MarkItDown 解析附件，按其输出标记裁剪 Excel sheet 与 PPT slide。"""

    def __init__(self) -> None:
        self._converter = MarkItDown()

    def parse(self, data: bytes, *, filename: str, content_type: str) -> ParsedArtifact:
        extension = filename.rpartition(".")[2].lower() if "." in filename else ""
        stream_info = StreamInfo(
            extension=f".{extension}" if extension else None,
            filename=filename,
            mimetype=content_type,
        )
        result = self._converter.convert_stream(
            io.BytesIO(data),
            stream_info=stream_info,
        )
        markdown = result.markdown.strip()
        sheets: tuple[str, ...] = ()
        slides: tuple[int, ...] = ()
        if extension in {"xls", "xlsx"}:
            sheets = tuple(_SHEET_HEADING.findall(markdown))
        elif extension == "pptx":
            slides = tuple(dict.fromkeys(int(number) for number in _SLIDE_MARKER.findall(markdown)))
        return ParsedArtifact(
            markdown=markdown,
            extension=extension,
            sheets=sheets,
            slides=slides,
        )

    @staticmethod
    def slice(
        parsed: ParsedArtifact,
        *,
        offset: int,
        limit: int,
        sheet: str | None,
        slide: int | None,
    ) -> tuple[str, int]:
        if parsed.extension in {"xls", "xlsx"}:
            if sheet is None:
                return "", 0
            content = _section_by_heading(parsed.markdown, sheet)
        elif parsed.extension == "pptx":
            if slide is None:
                return "", 0
            content = _section_by_marker(parsed.markdown, slide)
        else:
            content = parsed.markdown
        total = len(content)
        return content[offset : offset + limit], total


def _section_by_heading(markdown: str, name: str) -> str:
    headings = list(_SHEET_HEADING.finditer(markdown))
    for index, heading in enumerate(headings):
        if heading.group(1) != name:
            continue
        end = headings[index + 1].start() if index + 1 < len(headings) else len(markdown)
        return markdown[heading.start() : end].strip()
    return ""


def _section_by_marker(markdown: str, slide: int) -> str:
    matches = list(_SLIDE_MARKER.finditer(markdown))
    for index, match in enumerate(matches):
        if int(match.group(1)) != slide:
            continue
        end = matches[index + 1].start() if index + 1 < len(matches) else len(markdown)
        return markdown[match.end() : end].strip()
    return ""

