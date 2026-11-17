"""Skill 的动作层：SKILL.md 的 YAML 解析与序列化、zip bundle 的读写、上传与导出的编排、脚本执行。

解析与打包是 CPU 与解析工作，按 docs/short-transaction-design.md §3.4 在这里算好，结构化结果
（SkillBundle、SkillMdParses）作参数交给同步数据层 SkillService；临时目录、写文件与子进程同样在这里。
写入与导出拆成「数据层前置校验 → 动作层解析 → 数据层写入」，报错先后与解析挪出之前一致。
第 2 步过渡期仍持有调用方的 AsyncSession，在原事务里经 run_sync 调用数据层，事务边界不变（§18 第 2 步）。
"""

import asyncio
import io
import json
import mimetypes
import os
import re
import shutil
import tempfile
import zipfile
import zlib
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import SKILL_EXEC_INTERPRETERS, settings
from core.errors import AgentException
from core.executor import ExecResult, Executor
from harness.domain.tool import ScriptReader
from skill.bundle import (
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
from skill.models import SkillRecord
from skill.schemas import SkillDetailResponse, SkillValidateResult
from skill.service import (
    SkillService,
    SkillSource,
    read_enabled_skill_content,
    read_script_source,
)

# 解压上限按实际读出的字节累计,防 zip 炸弹伪造 header 中的 file_size。
MAX_UNCOMPRESSED_BYTES = 32 * 1024 * 1024
MAX_BUNDLE_FILES = 500
_READ_CHUNK_BYTES = 64 * 1024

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


async def create_from_zip(
    db: AsyncSession,
    workspace_id: int,
    actor_user_id: int,
    file_bytes: bytes,
) -> SkillRecord:
    """上传 zip 新建 skill；先校验写权限再解析，同名规则见 SkillService.create_bundle。"""
    await db.run_sync(
        lambda sync_db: SkillService(sync_db).require_write_access(workspace_id, actor_user_id)
    )
    bundle = parse_skill_zip(file_bytes)
    return await db.run_sync(
        lambda sync_db: SkillService(sync_db).create_bundle(workspace_id, actor_user_id, bundle)
    )


async def create_from_fields(
    db: AsyncSession,
    workspace_id: int,
    actor_user_id: int,
    *,
    name: str,
    description: str,
    body: str,
    version: str | None,
    compatibility: str | None,
    metadata: dict[str, Any] | None,
) -> SkillRecord:
    """JSON 新建：数据层校验写权限并给出 frontmatter，这里拼 SKILL.md 并回解校验，再写库。"""
    frontmatter = await db.run_sync(
        lambda sync_db: SkillService(sync_db).prepare_fields_create(
            workspace_id,
            actor_user_id,
            name=name,
            description=description,
            version=version,
            compatibility=compatibility,
            metadata=metadata,
        )
    )
    bundle = parse_skill_bundle(build_skill_md(frontmatter, body))
    return await db.run_sync(
        lambda sync_db: SkillService(sync_db).create_bundle(workspace_id, actor_user_id, bundle)
    )


async def update_from_fields(
    db: AsyncSession,
    workspace_id: int,
    skill_id: int,
    actor_user_id: int,
    *,
    name: str | None,
    description: str,
    body: str,
    version: str | None,
    compatibility: str | None,
    metadata: dict[str, Any] | None,
) -> SkillRecord:
    """JSON 更新：数据层校验并合并出 frontmatter，这里拼 SKILL.md 并回解校验，附属文件沿用原记录。"""
    draft = await db.run_sync(
        lambda sync_db: SkillService(sync_db).prepare_fields_update(
            workspace_id,
            skill_id,
            actor_user_id,
            name=name,
            description=description,
            version=version,
            compatibility=compatibility,
            metadata=metadata,
        )
    )
    bundle = parse_skill_bundle(build_skill_md(draft.frontmatter, body), draft.extra_files)
    return await db.run_sync(
        lambda sync_db: SkillService(sync_db).update_bundle(
            workspace_id, skill_id, actor_user_id, bundle
        )
    )


async def replace_from_zip(
    db: AsyncSession,
    workspace_id: int,
    skill_id: int,
    actor_user_id: int,
    file_bytes: bytes,
) -> SkillRecord:
    """用 zip 覆盖指定 skill；先校验写权限与存在性再解析，name 一致性见 SkillService.update_bundle。"""
    await db.run_sync(
        lambda sync_db: SkillService(sync_db).require_writable_skill(
            workspace_id, skill_id, actor_user_id
        )
    )
    bundle = parse_skill_zip(file_bytes)
    return await db.run_sync(
        lambda sync_db: SkillService(sync_db).update_bundle(
            workspace_id, skill_id, actor_user_id, bundle
        )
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


async def get_detail(db: AsyncSession, workspace_id: int, skill_id: int) -> SkillDetailResponse:
    """详情：先确认 skill 存在并取原文，解析正文、推断附属文件 MIME 后由数据层组装。"""
    source = await db.run_sync(
        lambda sync_db: SkillService(sync_db).get_source(workspace_id, skill_id)
    )
    parses = parse_skill_mds([source.content])
    mimes = guess_mimes(source.extra_files)
    return await db.run_sync(
        lambda sync_db: SkillService(sync_db).get_detail(workspace_id, skill_id, parses, mimes)
    )


async def export_zip(db: AsyncSession, workspace_id: int, skill_id: int) -> SkillArchive:
    """导出 zip,结构与上传一致,可直接用于 zip 覆盖或删除后重新上传。"""
    source = await db.run_sync(
        lambda sync_db: SkillService(sync_db).get_source(workspace_id, skill_id)
    )
    bundle = parse_skill_bundle(source.content, source.extra_files)
    return SkillArchive(name=source.name, data=build_skill_zip(bundle))


async def load_body(read: ScriptReader, workspace_id: int, name: str) -> str:
    """取已启用 skill 的 SKILL.md 正文,剥离 frontmatter(避免把 YAML 头喂给模型);原文经读脚本取。"""
    content = await read(read_enabled_skill_content, workspace_id, name)
    return parse_skill_md(content).body


# ---------- 脚本执行 ----------


async def run_script(
    read: ScriptReader,
    workspace_id: int,
    name: str,
    relative_path: str,
    args: list[str] | None = None,
    stdin_text: str | None = None,
    *,
    executor: Executor,
) -> ExecResult:
    """把整个 bundle 物化到临时目录后执行 scripts/ 下脚本,cwd 为 skill 根。

    skill 内容经读脚本取出，读事务在执行脚本之前就已结束。
    """
    if not settings.skill_exec_enabled:
        raise AgentException.message(
            "skill 脚本执行已被禁用(AGENTOS_SKILL_EXEC_ENABLED=false)"
        )
    rel = normalize_relative_path(relative_path)
    if not rel.startswith("scripts/"):
        raise AgentException.message(f"脚本路径必须位于 scripts/ 下: {relative_path!r}")
    _, ext = os.path.splitext(rel)
    interpreter = SKILL_EXEC_INTERPRETERS.get(ext)
    if not interpreter:
        raise AgentException.message(f"脚本扩展名 {ext!r} 不在解释器白名单内,拒绝执行")
    source = await read(read_script_source, workspace_id, name, rel)

    workdir = tempfile.mkdtemp(prefix="skillrun-")
    try:
        skill_root = await asyncio.to_thread(_materialize, Path(workdir).resolve(), source)
        argv = [*interpreter, str(skill_root / rel), *(args or [])]
        stdin_bytes = None
        if stdin_text is not None:
            stdin_bytes = stdin_text.encode("utf-8")
        # 最小 env 白名单:严禁下发 API Key、数据库连接串等敏感变量。
        env = {
            "PATH": os.environ.get("PATH", ""),
            "LANG": os.environ.get("LANG", "C.UTF-8"),
        }
        return await executor.run(
            workdir=str(skill_root),
            argv=argv,
            stdin=stdin_bytes,
            timeout=settings.skill_exec_timeout,
            env=env,
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def _materialize(workdir: Path, source: SkillSource) -> Path:
    """把 bundle 解码写入 workdir/{name}/,返回 skill 根;写盘前逐个校验路径不越出根目录。"""
    root = (workdir / normalize_relative_path(source.name)).resolve()
    if not root.is_relative_to(workdir):
        raise AgentException.message(f"skill 名称非法: {source.name!r}")
    files: dict[str, bytes] = {SKILL_MD: source.content.encode("utf-8")}
    for rel, entry in source.extra_files.items():
        files[rel] = decode_file(entry)
    for rel, data in files.items():
        dest = (root / normalize_relative_path(rel)).resolve()
        if not dest.is_relative_to(root):
            raise AgentException.message(f"资源路径越出 skill 根目录: {rel!r}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
    return root
