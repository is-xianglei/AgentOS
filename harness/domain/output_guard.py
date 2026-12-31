"""识别模型误写进正文的工具调用标记，不解析或执行其中的任何参数。"""

import re

_FENCE = re.compile(r" {0,3}(`{3,}|~{3,})(.*)")
_TAG = re.compile(
    r" {0,3}<[|｜]+[\w-]+[|｜]+[ \t]*"
    r"(?:(?:(?:tool|function)_)?calls?\s*>\s*(?:<|$)|invoke\s+name\s*=)",
    re.IGNORECASE,
)
_WRAPPER = re.compile(r" {0,3}<(?:tool|function)_calls>\s*", re.IGNORECASE)
_INVOKE = re.compile(r"\s*<invoke\s+name\s*=", re.IGNORECASE)


class InvalidToolOutput(ValueError):
    """助手回复无法作为有效的工具请求或普通正文发布。"""


class ToolMarkupGuard:
    """只检查代码块外的独立调用标记。暂存可疑行，避免分包后把标记提前发给客户端。"""

    def __init__(self) -> None:
        self._parts: list[str] = []
        self._prefix = ""
        self._fence = ""
        self._wrapper = False

    @property
    def pending(self) -> bool:
        return self._wrapper or (not self._fence and self._prefix.lstrip(" ").startswith("<"))

    def feed(self, text: str, *, final: bool = False) -> None:
        for piece in text.splitlines(keepends=True):
            self._parts.append(piece)
            if len(self._prefix) < 4:
                self._prefix += piece[: 4 - len(self._prefix)]
            if piece.endswith(("\n", "\r")):
                self._check_line()
        if final:
            self._check_line()
            self._wrapper = False

    def _check_line(self) -> None:
        line = "".join(self._parts).rstrip("\r\n")
        self._parts.clear()
        self._prefix = ""
        fence = _FENCE.match(line)
        if self._fence:
            if fence and fence[1].startswith(self._fence) and not fence[2].strip():
                self._fence = ""
            return
        if fence:
            self._fence = fence[1]
            self._wrapper = False
            return
        if not line.strip():
            return
        wrapper = _WRAPPER.match(line)
        body = line[wrapper.end() :] if wrapper else line
        if _TAG.match(line) or ((wrapper or self._wrapper) and _INVOKE.match(body)):
            raise InvalidToolOutput("模型将工具调用写入了正文，该次调用未执行，请重试")
        self._wrapper = bool(wrapper and not body)
