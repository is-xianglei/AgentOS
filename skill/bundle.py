"""Skill bundle 的值类型与纯规则：数据层只用这里，不解析 YAML、不读写 zip、不推断 MIME。

SKILL.md 的 YAML 解析与序列化、zip 的读写属于 CPU 与解析工作，在动作层 skill/actions.py 算好，
解析结果经 SkillMdParses 交给数据层（docs/short-transaction-design.md §3.4）。MIME 推断用的 mimetypes
首次调用会读系统 MIME 文件，同样在动作层算好，经 SkillMimes 交给数据层。
"""

import base64
import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from core.errors import AgentException

SKILL_MD = "SKILL.md"
ENCODING_UTF8 = "utf-8"
ENCODING_BASE64 = "base64"

# 名称规则对齐 Agent Skills 规范:小写字母数字,以单个连字符分段;长度与 DB 列 String(64) 对齐。
NAME_MAX_LENGTH = 64
DESCRIPTION_MAX_LENGTH = 1024
COMPATIBILITY_MAX_LENGTH = 500
VERSION_MAX_LENGTH = 32
_NAME_RE = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")


def invalid_bundle(message: str) -> AgentException:
    """构造 400 业务错误；bundle 内容不合法都属于客户端输入问题。"""
    return AgentException.message(message, status_code=400)


@dataclass(frozen=True)
class ParsedSkill:
    """SKILL.md 解析结果:frontmatter(JSON 安全的 dict)+ 正文 body(已 strip)。"""

    frontmatter: dict[str, Any]
    body: str


class SkillMdParses:
    """动作层预先算好的 SKILL.md 解析结果，按原文索引：成功为 ParsedSkill，失败为解析报错。

    数据层在原来解析 YAML 的位置调用 parse()，失败时在那里抛出动作层记下的报错，
    所以权限、存在性等前置校验与解析报错的先后不变。查不到原文说明内容在动作层解析之后被改了，按冲突处理。
    """

    def __init__(self, results: Mapping[str, ParsedSkill | AgentException] | None = None) -> None:
        self._results = dict(results or {})

    @classmethod
    def of(cls, parsed: Iterable[tuple[str, ParsedSkill]]) -> SkillMdParses:
        """由已解析成功的 (原文, 结果) 构造，如动作层读完的官方预置。"""
        return cls(dict(parsed))

    def parse(self, text: str) -> ParsedSkill:
        result = self._results.get(text)
        if result is None:
            raise AgentException.message("Skill 内容在解析之后发生了变化，请重试", status_code=409)
        if isinstance(result, AgentException):
            raise result
        return result


class SkillMimes:
    """动作层按扩展名推断好的 MIME，按附属文件的相对路径索引。

    数据层在组装资源清单时调用 of()；查不到说明附属文件在动作层取路径之后被改了，按冲突处理。
    """

    def __init__(self, mimes: Mapping[str, str]) -> None:
        self._mimes = dict(mimes)

    def of(self, relative_path: str) -> str:
        mime = self._mimes.get(relative_path)
        if mime is None:
            raise AgentException.message("Skill 附属文件在读取之后发生了变化，请重试", status_code=409)
        return mime


@dataclass(frozen=True)
class SkillBundle:
    """规范化的 skill 包:SKILL.md 原文 + 附属文件,落库与导出都以它为准。

    经 from_content() 构造即保证 SKILL.md 已通过校验。
    extra_files 形如 {相对路径: {"encoding": "utf-8" | "base64", "content": str}},不含 SKILL.md。
    """

    content: str
    parsed: ParsedSkill
    extra_files: dict[str, dict[str, str]] = field(default_factory=dict)

    @classmethod
    def from_content(
        cls,
        content: str,
        extra_files: dict[str, dict[str, str]] | None,
        parses: SkillMdParses,
    ) -> SkillBundle:
        """校验 SKILL.md 并构造；YAML 解析结果取自动作层算好的 parses，报错先后与原文现解析一致。"""
        if "\x00" in content:
            raise invalid_bundle("SKILL.md 不允许包含 NUL 字符")
        parsed = parses.parse(content)
        validate_frontmatter(parsed.frontmatter)
        return cls(content=content, parsed=parsed, extra_files=dict(extra_files or {}))

    @property
    def name(self) -> str:
        return self.parsed.frontmatter["name"]

    @property
    def description(self) -> str:
        return self.parsed.frontmatter["description"]

    @property
    def version(self) -> str | None:
        version = self.parsed.frontmatter.get("version")
        return str(version) if version is not None else None

    @property
    def skill_hash(self) -> str:
        return compute_skill_hash(self.content, self.extra_files)


def validate_frontmatter(fm: dict[str, Any]) -> None:
    """校验 frontmatter 必填与长度规则;未知顶层字段不拒绝,原样保留。"""
    name = fm.get("name")
    if not isinstance(name, str) or not name.strip():
        # YAML 1.1 会把 off/no/123 这类裸值解析成非字符串,同样落到这里。
        raise invalid_bundle("frontmatter 的 name 缺失、为空或不是字符串(off、no 等裸值需加引号)")
    if len(name) > NAME_MAX_LENGTH:
        raise invalid_bundle(f"name 长度超过 {NAME_MAX_LENGTH} 字符: {len(name)}")
    if not _NAME_RE.fullmatch(name):
        raise invalid_bundle(
            f"name 只能由小写字母、数字和单个连字符组成,且不能以连字符开头或结尾: {name!r}"
        )
    description = fm.get("description")
    if not isinstance(description, str) or not description.strip():
        raise invalid_bundle("frontmatter 缺少必填字段 description 或其为空")
    if len(description) > DESCRIPTION_MAX_LENGTH:
        raise invalid_bundle(
            f"description 长度超过 {DESCRIPTION_MAX_LENGTH} 字符: {len(description)}"
        )
    compatibility = fm.get("compatibility")
    if compatibility is not None and (
        not isinstance(compatibility, str) or len(compatibility) > COMPATIBILITY_MAX_LENGTH
    ):
        raise invalid_bundle(f"compatibility 若存在须为字符串且 ≤{COMPATIBILITY_MAX_LENGTH} 字符")
    metadata = fm.get("metadata")
    if metadata is not None and not isinstance(metadata, dict):
        raise invalid_bundle("metadata 若存在须为映射(dict)")
    version = fm.get("version")
    # 与 DB 列 String(32) 对齐,避免超长值落库时才以数据库错误暴露。
    if version is not None and len(str(version)) > VERSION_MAX_LENGTH:
        raise invalid_bundle(f"version 长度超过 {VERSION_MAX_LENGTH} 字符")


def compute_skill_hash(content: str, extra_files: dict[str, dict[str, str]]) -> str:
    """对规范化 bundle 求 sha256:同内容不同时间打包得到相同哈希,作为幂等写入判重键。"""
    canonical = json.dumps(
        {"content": content, "extra_files": extra_files},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def encode_file(data: bytes) -> dict[str, str]:
    """能按 UTF-8 解码且不含 NUL 的存为文本,否则存 base64(PostgreSQL JSONB 不接受 NUL)。"""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        text = None
    if text is not None and "\x00" not in text:
        return {"encoding": ENCODING_UTF8, "content": text}
    return {"encoding": ENCODING_BASE64, "content": base64.b64encode(data).decode("ascii")}


def decode_file(entry: dict[str, str]) -> bytes:
    """encode_file 的逆操作，还原文件原始字节。"""
    if entry["encoding"] == ENCODING_BASE64:
        return base64.b64decode(entry["content"])
    return entry["content"].encode("utf-8")


def normalize_relative_path(raw: str) -> str:
    """校验并规范化相对 skill 根的路径;拒绝空路径、绝对路径、盘符、NUL 和 .. 段。

    先把反斜杠归一化为 /,避免 Windows 风格的 `..\\` 绕过 .. 检查;空段与 . 段直接折叠。
    """
    if not raw or "\x00" in raw:
        raise invalid_bundle(f"非法的资源相对路径: {raw!r}")
    norm = raw.replace("\\", "/")
    if norm.startswith("/") or _WINDOWS_DRIVE_RE.match(norm):
        raise invalid_bundle(f"资源相对路径不允许绝对路径或盘符: {raw!r}")
    parts = [part for part in norm.split("/") if part not in ("", ".")]
    if ".." in parts:
        raise invalid_bundle(f"资源相对路径含 .. 段: {raw!r}")
    if not parts:
        raise invalid_bundle(f"非法的资源相对路径: {raw!r}")
    return "/".join(parts)
