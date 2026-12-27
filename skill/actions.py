"""Skill 的动作层：SKILL.md 的 YAML 解析与序列化、zip bundle 的读写、上传与导出的编排、脚本执行前的准备。

解析与打包是 CPU 与解析工作，在这里算好，结构化结果
（SkillBundle、SkillMdParses）作参数交给 SkillService；脚本本身在会话沙箱里执行（SkillRun 工具）。
写入与导出拆成「读取操作前置校验 → 动作层解析 → 写入操作」，报错先后与解析挪出之前一致；脚本在 skill/service.py 末尾，
各自使用异步会话。JSON 更新沿用原有的 frontmatter 与附属文件，写回按读到的
内容哈希条件写，期间被别人改过即报 409。
"""

import io
import json
import mimetypes
import os
import re
import zipfile
import zlib
from collections.abc import Iterable
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any
from uuid import UUID

import yaml
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import SKILL_EXEC_INTERPRETERS, settings
from core.errors import AgentException
from skill import service as skill_scripts
from skill.bundle import (
    ENCODING_UTF8,
    SKILL_MD,
    ParsedSkill,
    SkillBundle,
    SkillMdParses,
    SkillMimes,
    decode_file,
    encode_file,
    invalid_bundle,
    normalize_relative_path,
)
from skill.schemas import SkillDetailResponse, SkillResponse, SkillValidateResult
from skill.service import read_script_source

# 解压上限按实际读出的字节累计,防 zip 炸弹伪造 header 中的 file_size。
MAX_UNCOMPRESSED_BYTES = 32 * 1024 * 1024
MAX_BUNDLE_FILES = 500
_READ_CHUNK_BYTES = 64 * 1024
_BUILTIN_ROOT = Path(__file__).with_name("builtin")

# 打包工具噪声:任一路径段命中即忽略整个成员。
_IGNORED_SEGMENTS = frozenset({"__MACOSX", "__pycache__", ".git"})

# 首行须为 ---,捕获两个 --- 之间的 YAML 与其后的正文。
_FRONTMATTER_RE = re.compile(r"^---\s*\n(.*?)\n---\s*\n?(.*)", re.DOTALL)


@dataclass(frozen=True)
class SkillArchive:
    """导出结果:name 用作下载文件名,data 为 zip 字节。"""

    name: str
    data: bytes


# ---------- SKILL.md 的解析与序列化 ----------


def parse_skill_md(text: str) -> ParsedSkill:
    """解析 SKILL.md 文本为 frontmatter + body;无合法 frontmatter 或 YAML 非映射时抛错。"""
    match = _FRONTMATTER_RE.match(text)
    if match is None:
        raise invalid_bundle("SKILL.md 缺少合法的 frontmatter(首行须为 ---,且存在第二个 --- 分隔)")
    raw_frontmatter = match.group(1)
    body = match.group(2)
    try:
        loaded = yaml.safe_load(raw_frontmatter)
    except yaml.YAMLError as exc:
        raise invalid_bundle(f"frontmatter YAML 解析失败: {exc}") from exc
    if not isinstance(loaded, dict):
        raise invalid_bundle("frontmatter 必须是 YAML 映射(key: value 结构)")
    return ParsedSkill(frontmatter=_to_json_safe(loaded), body=body.strip())


def _to_json_safe(data: dict[Any, Any]) -> dict[str, Any]:
    """把 YAML 解析出的日期等非 JSON 类型转为字符串,保证可写入 JSONB 且哈希稳定。"""
    try:
        return json.loads(json.dumps(data, ensure_ascii=False, default=str))
    except (TypeError, ValueError) as exc:
        raise invalid_bundle(f"frontmatter 含无法序列化的结构: {exc}") from exc


def parse_skill_mds(texts: Iterable[str]) -> SkillMdParses:
    """逐个解析 SKILL.md 原文，失败的记下报错而不抛出，由数据层在原来解析的位置抛出。"""
    results: dict[str, ParsedSkill | AgentException] = {}
    for text in texts:
        if text in results:
            continue
        try:
            results[text] = parse_skill_md(text)
        except AgentException as exc:
            results[text] = exc
    return SkillMdParses(results)


def parse_skill_bundle(
    content: str,
    extra_files: dict[str, dict[str, str]] | None = None,
) -> SkillBundle:
    """解析并校验 SKILL.md，构造 SkillBundle；校验规则与数据层对快照的校验是同一个 from_content。"""
    return SkillBundle.from_content(content, extra_files, parse_skill_mds([content]))


@cache
def load_builtin_skills(names: tuple[str, ...]) -> tuple[SkillBundle, ...]:
    """仅按上下文注册表声明的目录装载。模型传入的名称和路径只用于查询已解析的包。"""
    bundles: list[SkillBundle] = []
    for name in names:
        if normalize_relative_path(name) != name or "/" in name:
            raise invalid_bundle("平台技能目录名不合法")
        root = _BUILTIN_ROOT / name
        if _BUILTIN_ROOT.is_symlink() or root.is_symlink() or not root.is_dir():
            raise invalid_bundle(f"平台技能目录不可用: {name}")
        extras: dict[str, dict[str, str]] = {}
        content = None
        try:
            for path in root.rglob("*"):
                if path.is_symlink():
                    raise invalid_bundle(f"平台技能不允许符号链接: {name}")
                if path.is_dir() or path.name == ".DS_Store":
                    continue
                relative = path.relative_to(root).as_posix()
                if not path.is_file() or normalize_relative_path(relative) != relative:
                    raise invalid_bundle(f"平台技能文件路径不合法: {name}")
                if relative == SKILL_MD:
                    content = path.read_text(encoding="utf-8")
                    continue
                if not (
                    (relative.startswith(("rules/", "references/")) and path.suffix == ".md")
                    or (relative.startswith("examples/") and path.suffix in {".ts", ".tsx"})
                ):
                    raise invalid_bundle(f"平台技能只能包含只读规则和示例: {name}")
                entry = encode_file(path.read_bytes())
                if entry["encoding"] != ENCODING_UTF8:
                    raise invalid_bundle(f"平台技能资源必须为 UTF-8 文本: {name}")
                extras[relative] = entry
        except (OSError, UnicodeError) as exc:
            raise AgentException.message(f"平台技能读取失败: {name}") from exc
        if content is None:
            raise invalid_bundle(f"平台技能缺少 SKILL.md: {name}")
        bundle = parse_skill_bundle(content, extras)
        if bundle.name != name:
            raise invalid_bundle(f"平台技能名称与目录不一致: {name}")
        bundles.append(bundle)
    return tuple(bundles)


def build_skill_md(frontmatter: dict[str, Any], body: str) -> str:
    """把 JSON 字段拼成 SKILL.md 原文。

    只做序列化;调用方须经 parse_skill_bundle() 回解校验,保证与上传共用一套规则。
    """
    dumped = yaml.safe_dump(frontmatter, allow_unicode=True, sort_keys=False)
    return f"---\n{dumped}---\n\n{body.strip()}\n"


# ---------- zip bundle 的读写 ----------


def parse_skill_zip(file_bytes: bytes) -> SkillBundle:
    """解析 zip bundle:层级最浅的 SKILL.md 所在目录为 skill 根,根外成员与打包噪声忽略。"""
    try:
        zf = zipfile.ZipFile(io.BytesIO(file_bytes))
    except zipfile.BadZipFile as exc:
        raise invalid_bundle(f"非法的 zip 文件: {exc}") from exc

    with zf:
        members: list[tuple[str, zipfile.ZipInfo]] = []
        for info in zf.infolist():
            if info.is_dir():
                continue
            # 先规范化再判断忽略与根前缀,保证 root 外的穿越路径同样被拒绝。
            path = normalize_relative_path(info.filename)
            if not _is_ignored(path):
                members.append((path, info))
        root_prefix = _resolve_root_prefix([path for path, _ in members])

        files: dict[str, bytes] = {}
        total_bytes = 0
        for path, info in members:
            # skill 根之外的成员（如同级的其他目录）直接忽略。
            if not path.startswith(root_prefix):
                continue
            rel = path[len(root_prefix):]
            # 不同写法规范化后可能落到同一路径，例如 a//b 与 a/./b。
            if rel in files:
                raise invalid_bundle(f"bundle 内存在重复路径: {rel!r}")
            if len(files) >= MAX_BUNDLE_FILES:
                raise invalid_bundle(f"bundle 文件数超过上限 {MAX_BUNDLE_FILES}")
            # 每个成员只能使用剩余的解压额度，所有成员合计不超过 MAX_UNCOMPRESSED_BYTES。
            remaining_bytes = MAX_UNCOMPRESSED_BYTES - total_bytes
            data = _read_member(zf, info, remaining_bytes)
            total_bytes += len(data)
            files[rel] = data

    _reject_file_dir_conflicts(files)
    content = _decode_skill_md(files.pop(SKILL_MD))
    extra_files = {rel: encode_file(data) for rel, data in sorted(files.items())}
    return parse_skill_bundle(content, extra_files)


def build_skill_zip(bundle: SkillBundle) -> bytes:
    """导出为 zip,目录结构 {name}/SKILL.md + 附属文件,可直接重新上传。"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{bundle.name}/{SKILL_MD}", bundle.content.encode("utf-8"))
        for rel, entry in sorted(bundle.extra_files.items()):
            zf.writestr(f"{bundle.name}/{rel}", decode_file(entry))
    return buffer.getvalue()


def _is_ignored(path: str) -> bool:
    """判断是否为打包工具产生的噪声文件，如 macOS 的 __MACOSX 目录与 ._ 资源分叉文件。"""
    parts = path.split("/")
    if _IGNORED_SEGMENTS.intersection(parts):
        return True
    base = parts[-1]
    return base == ".DS_Store" or base.startswith("._")


def _resolve_root_prefix(paths: list[str]) -> str:
    """返回层级最浅的 SKILL.md 所在目录前缀(含末尾 /,根级为 "");找不到时报错。"""
    candidates = [path for path in paths if path.rsplit("/", 1)[-1] == SKILL_MD]
    if not candidates:
        raise invalid_bundle("bundle 缺少 SKILL.md(根级或任一目录内均可)")
    # 先比目录层级，层级相同时取路径更短的，保证同一个包每次选出的根目录相同。
    chosen = min(candidates, key=lambda path: (path.count("/"), len(path)))
    head, _, _ = chosen.rpartition("/")
    return f"{head}/" if head else ""


def _read_member(zf: zipfile.ZipFile, info: zipfile.ZipInfo, remaining: int) -> bytes:
    """分块读取单个成员,累计超出剩余额度立即中止,不信任 header 声明的大小。"""
    chunks: list[bytes] = []
    size = 0
    try:
        with zf.open(info) as stream:
            while chunk := stream.read(_READ_CHUNK_BYTES):
                size += len(chunk)
                if size > remaining:
                    raise invalid_bundle(
                        f"bundle 解压后总大小超过上限 {MAX_UNCOMPRESSED_BYTES} 字节"
                    )
                chunks.append(chunk)
    except (zipfile.BadZipFile, zlib.error, EOFError, RuntimeError, NotImplementedError) as exc:
        # RuntimeError 来自加密成员,NotImplementedError 来自不支持的压缩算法。
        raise invalid_bundle(f"无法读取 zip 成员 {info.filename!r}: {exc}") from exc
    return b"".join(chunks)


def _reject_file_dir_conflicts(files: dict[str, bytes]) -> None:
    """同一路径既是文件又是目录时无法还原到磁盘,导出和脚本执行都会失败,提前拒绝。"""
    for rel in files:
        parts = rel.split("/")
        for depth in range(1, len(parts)):
            parent = "/".join(parts[:depth])
            if parent in files:
                raise invalid_bundle(f"bundle 内路径冲突: {parent!r} 既是文件又是目录")


def _decode_skill_md(data: bytes) -> str:
    """严格按 UTF-8 解码 SKILL.md(容忍 BOM),不做替换字符兜底。"""
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise invalid_bundle("SKILL.md 必须是 UTF-8 编码") from exc


# ---------- 上传、写入与导出：数据层前置校验 → 解析 → 数据层写入 ----------


async def create_from_zip(db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    file_bytes: bytes,
) -> SkillResponse:
    """上传 zip 新建 skill；先校验写权限再解析，同名规则见 SkillService.create_bundle。"""
    await skill_scripts.check_write_access(db, workspace_id, actor_user_id)
    bundle = parse_skill_zip(file_bytes)
    return await skill_scripts.create_skill(db, workspace_id, actor_user_id, bundle)


async def create_from_fields(db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    *,
    name: str,
    description: str,
    body: str,
    version: str | None,
    compatibility: str | None,
    metadata: dict[str, Any] | None,
) -> SkillResponse:
    """JSON 新建：数据层校验写权限并给出 frontmatter，这里拼 SKILL.md 并回解校验，再写库。"""
    fields = {
        "name": name,
        "description": description,
        "version": version,
        "compatibility": compatibility,
        "metadata": metadata,
    }
    frontmatter = await skill_scripts.prepare_fields_create(
        db,
        workspace_id,
        actor_user_id,
        fields,
    )
    bundle = parse_skill_bundle(build_skill_md(frontmatter, body))
    return await skill_scripts.create_skill(db, workspace_id, actor_user_id, bundle)


async def update_from_fields(db: AsyncSession,
    workspace_id: UUID,
    skill_id: UUID,
    actor_user_id: UUID,
    *,
    name: str | None,
    description: str,
    body: str,
    version: str | None,
    compatibility: str | None,
    metadata: dict[str, Any] | None,
) -> SkillResponse:
    """JSON 更新：数据层校验并合并出 frontmatter，这里拼 SKILL.md 并回解校验，附属文件沿用原记录；
    写回时记录已不是合并所依据的内容即报 409。"""
    fields = {
        "name": name,
        "description": description,
        "version": version,
        "compatibility": compatibility,
        "metadata": metadata,
    }
    draft = await skill_scripts.prepare_fields_update(
        db,
        workspace_id,
        skill_id,
        actor_user_id,
        fields,
    )
    bundle = parse_skill_bundle(build_skill_md(draft.frontmatter, body), draft.extra_files)
    return await skill_scripts.update_skill(
        db,
        workspace_id,
        skill_id,
        actor_user_id,
        bundle,
        draft.base_hash,
    )


async def replace_from_zip(db: AsyncSession,
    workspace_id: UUID,
    skill_id: UUID,
    actor_user_id: UUID,
    file_bytes: bytes,
) -> SkillResponse:
    """用 zip 覆盖指定 skill；先校验写权限与存在性再解析，name 一致性见 SkillService.update_bundle。"""
    await skill_scripts.check_writable_skill(db, workspace_id, skill_id, actor_user_id)
    bundle = parse_skill_zip(file_bytes)
    return await skill_scripts.replace_skill(
        db, workspace_id, skill_id, actor_user_id, bundle
    )


def validate_zip(file_bytes: bytes) -> SkillValidateResult:
    """上传预检，只解析不落库。"""
    try:
        bundle = parse_skill_zip(file_bytes)
    except AgentException as exc:
        return SkillValidateResult(ok=False, errors=[exc.message])
    return SkillValidateResult(ok=True, name=bundle.name, description=bundle.description)


def guess_mime(relative_path: str) -> str:
    """按扩展名猜测 MIME 类型，猜不出时按二进制处理。

    mimetypes 首次调用会读系统 MIME 文件，所以只在动作层调用，结果经 SkillMimes 交给数据层。
    """
    return mimetypes.guess_type(relative_path)[0] or "application/octet-stream"


def guess_mimes(relative_paths: Iterable[str]) -> SkillMimes:
    """一批附属文件的 MIME，供数据层组装资源清单。"""
    return SkillMimes({path: guess_mime(path) for path in relative_paths})


async def get_detail(db: AsyncSession, workspace_id: UUID, skill_id: UUID) -> SkillDetailResponse:
    """详情：先确认 skill 存在并取原文，解析正文、推断附属文件 MIME 后由数据层组装（附属文件在两次读取之间
    变了按冲突处理）。"""
    source = await skill_scripts.read_skill_source(db, workspace_id, skill_id)
    parses = parse_skill_mds([source.content])
    mimes = guess_mimes(source.extra_files)
    return await skill_scripts.read_skill_detail(db, workspace_id, skill_id, parses, mimes)


async def export_zip(db: AsyncSession, workspace_id: UUID, skill_id: UUID) -> SkillArchive:
    """导出 zip,结构与上传一致,可直接用于 zip 覆盖或删除后重新上传。"""
    source = await skill_scripts.read_skill_source(db, workspace_id, skill_id)
    bundle = parse_skill_bundle(source.content, source.extra_files)
    return SkillArchive(name=source.name, data=build_skill_zip(bundle))


# ---------- 脚本执行 ----------


@dataclass(frozen=True)
class SkillScript:
    """要在会话沙箱里运行的技能脚本：整个 bundle 的文件（相对技能根）、解释器与脚本相对路径。"""

    name: str
    files: dict[str, bytes]
    interpreter: tuple[str, ...]
    relative_path: str


async def prepare_script(
    db: AsyncSession,
    workspace_id: UUID,
    name: str,
    relative_path: str,
) -> SkillScript:
    """校验脚本路径与解释器白名单，取出整个 bundle；执行在会话沙箱里，由 SkillRun 工具经 ctx.sandbox 完成。

    skill 内容在调用方（工具执行器）的事务里取出；名称与路径都按 bundle 规则规范化，不越出技能根。
    """
    if not settings.skill_exec_enabled:
        raise AgentException.message(
            "skill 脚本执行已被禁用(AGENTOS_SKILL_EXEC_ENABLED=false)",
            status_code=403,
            error_code="SKILL_SCRIPT_EXECUTION_DISABLED",
        )
    rel = normalize_relative_path(relative_path)
    if not rel.startswith("scripts/"):
        raise AgentException.message(
            f"脚本路径必须位于 scripts/ 下: {relative_path!r}",
            {"field": "relative_path"},
            status_code=400,
            error_code="SKILL_SCRIPT_PATH_INVALID",
        )
    _, ext = os.path.splitext(rel)
    interpreter = SKILL_EXEC_INTERPRETERS.get(ext)
    if not interpreter:
        raise AgentException.message(
            f"脚本扩展名 {ext!r} 不在解释器白名单内,拒绝执行",
            {"field": "relative_path"},
            status_code=400,
            error_code="SKILL_SCRIPT_INTERPRETER_UNSUPPORTED",
        )
    source = await read_script_source(db, workspace_id, name, rel)
    skill_name = normalize_relative_path(source.name)
    if "/" in skill_name:
        raise AgentException.message(
            f"skill 名称非法: {source.name!r}",
            status_code=400,
            error_code="SKILL_NAME_INVALID",
        )
    files: dict[str, bytes] = {SKILL_MD: source.content.encode("utf-8")}
    for path, entry in source.extra_files.items():
        files[normalize_relative_path(path)] = decode_file(entry)
    return SkillScript(
        name=skill_name, files=files, interpreter=tuple(interpreter), relative_path=rel
    )
