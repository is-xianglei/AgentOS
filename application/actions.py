"""应用源码包校验与对象存储读写。"""

import asyncio
import hashlib
import io
import json
import stat
import zipfile
import zlib
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path, PurePosixPath
from typing import Any
from uuid import UUID

from redis.exceptions import RedisError

from application.models import ApplicationArtifactRecord
from application.runtime_versions import SUPPORTED_RUNTIME_SDK_VERSIONS
from core import object_storage
from core.errors import AgentException
from core.redis_client import build_redis_clients
from core.storage_names import APPLICATION_SOURCE, APPLICATION_SOURCE_GRANT, redis_prefix

TEMPLATE_ROOT = Path(__file__).resolve().parents[1] / "deploy/cube-template"


MAX_SOURCE_BYTES = 32 * 1024 * 1024
MAX_EDITABLE_FILE_BYTES = 2 * 1024 * 1024
_MAX_EXPANDED_BYTES = 128 * 1024 * 1024
_MAX_FILES = 10_000


@dataclass(frozen=True)
class SourceArchive:
    digest: str
    size: int
    key: str


def _validate_zip(data: bytes) -> str:
    if not data or len(data) > MAX_SOURCE_BYTES:
        raise AgentException.message("源码 ZIP 为空或超过 32 MiB", status_code=413)
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            entries = archive.infolist()
            if (
                len(entries) > _MAX_FILES
                or sum(item.file_size for item in entries) > _MAX_EXPANDED_BYTES
            ):
                raise AgentException.message(
                    "源码 ZIP 解压后超过大小或文件数量限制", status_code=422
                )
            paths: set[str] = set()
            files: set[PurePosixPath] = set()
            for item in entries:
                name = item.orig_filename.rstrip("/")
                path = PurePosixPath(name)
                parts = name.split("/")
                is_link = stat.S_ISLNK(item.external_attr >> 16)
                if (
                    not name
                    or any(part in {"", ".", "..", ".git", "node_modules"} for part in parts)
                    or "\\" in name
                    or ":" in name
                    or "\x00" in name
                    or parts[0] in {"dist", ".vite", ".deno", "application_dict"}
                    or is_link
                    or name in paths
                    or item.flag_bits & 1
                ):
                    raise AgentException.message("源码 ZIP 包含不支持的文件或路径", status_code=422)
                paths.add(name)
                if not item.is_dir():
                    files.add(path)
            if any(parent in files for name in paths for parent in PurePosixPath(name).parents):
                raise AgentException.message("源码 ZIP 的文件与目录路径冲突", status_code=422)
            if PurePosixPath("package.json") not in files or archive.testzip() is not None:
                raise AgentException.message(
                    "源码 ZIP 必须完整且根目录包含 package.json", status_code=422
                )
    except (zipfile.BadZipFile, NotImplementedError, OSError, EOFError, zlib.error) as exc:
        raise AgentException.message("无法读取源码 ZIP", status_code=422) from exc
    return hashlib.sha256(data).hexdigest()


def paths_overlap(first: str, second: str) -> bool:
    return first == second or first.startswith(f"{second}/") or second.startswith(f"{first}/")


def read_editable_source(data: bytes, protected_files: tuple[str, ...]) -> dict[str, bytes]:
    """主线工具和成员材料共用同一解包边界，保护文件不交给模型。"""
    _validate_zip(data)
    files: dict[str, bytes] = {}
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        for item in archive.infolist():
            if item.is_dir():
                continue
            path = item.orig_filename
            if item.file_size > MAX_EDITABLE_FILE_BYTES:
                raise AgentException.message(
                    "应用文件超过 2 MiB", {"path": path}, status_code=413
                )
            if any(paths_overlap(path, protected) for protected in protected_files):
                continue
            files[path] = archive.read(item)
    return files


async def validate_source(data: bytes) -> SourceArchive:
    digest = await asyncio.to_thread(_validate_zip, data)
    key = APPLICATION_SOURCE.pattern.format(shard=digest[:2], digest=digest)
    return SourceArchive(digest=digest, size=len(data), key=key)


async def store_source(source: SourceArchive, data: bytes) -> None:
    try:
        await object_storage.put_object(source.key, data, "application/zip")
    except object_storage.ObjectStorageUnavailable as exc:
        raise AgentException.message(
            "应用源码存储暂不可用", status_code=503, error_code="application_storage_unavailable"
        ) from exc


def _archive(files: dict[str, bytes]) -> bytes:
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w") as output:
        for name, content in sorted(files.items()):
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            output.writestr(info, content, compress_type=zipfile.ZIP_DEFLATED)
    return result.getvalue()


def template_source() -> bytes:
    project = TEMPLATE_ROOT / "frontend-template"
    files = {}
    for path in project.rglob("*"):
        relative = path.relative_to(project)
        if any(
            part in {"node_modules", ".git", "dist", ".vite", ".deno", ".DS_Store"}
            for part in relative.parts
        ):
            continue
        if path.is_symlink():
            raise ValueError("模板含符号链接")
        if path.is_file():
            files[relative.as_posix()] = path.read_bytes()
    return _archive(files)


def normalize_source(
    data: bytes, baseline: bytes, protected_files: list[str], *, upgrade: bool = False
) -> bytes:
    """只允许平台在升级模板时替换受保护文件，上传时可省略这些文件。"""
    _validate_zip(data)
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        files = {
            entry.filename: archive.read(entry)
            for entry in archive.infolist()
            if not entry.is_dir()
        }
    with zipfile.ZipFile(io.BytesIO(baseline)) as template:
        for name in protected_files:
            try:
                original = template.read(name)
            except KeyError as exc:
                raise AgentException.message("模板保护清单缺少对应文件", status_code=409) from exc
            if not upgrade and name in files and files[name] != original:
                raise AgentException.message(
                    "应用源码修改了平台保护文件",
                    {"path": name},
                    status_code=422,
                    error_code="application_file_protected",
                )
            files[name] = original
    normalized = _archive(files)
    _validate_zip(normalized)
    return normalized


async def source_grant(
    version_id: UUID, user_id: UUID, artifact_id: UUID, *, issue: bool = False
) -> bool:
    """跨节点识别尚未写入草稿的上传，避免只凭制品 ID 跨应用引用源码。"""
    suffix = APPLICATION_SOURCE_GRANT.pattern.format(
        version_id=version_id, user_id=user_id, artifact_id=artifact_id
    )
    key = f"{redis_prefix()}:{suffix}"
    clients = build_redis_clients(block_ms=1000)
    try:
        if issue:
            return bool(await clients.command.set(key, "1", ex=3600))
        return bool(await clients.command.exists(key))
    except RedisError as exc:
        raise AgentException.message("暂时无法确认源码上传记录", status_code=503) from exc
    finally:
        await clients.aclose()


async def read_source(artifact: ApplicationArtifactRecord) -> bytes:
    """读取并校验已登记源码制品的长度和内容哈希。"""
    expected_key = APPLICATION_SOURCE.pattern.format(
        shard=artifact.content_hash[:2],
        digest=artifact.content_hash,
    )
    if artifact.kind != "source" or artifact.storage_key != expected_key:
        raise AgentException.message(
            "应用源码制品元数据无效", status_code=422, error_code="application_source_invalid"
        )
    try:
        data = await object_storage.get_object(artifact.storage_key)
    except object_storage.ObjectStorageUnavailable as exc:
        raise AgentException.message(
            "应用源码存储暂不可用", status_code=503, error_code="application_storage_unavailable"
        ) from exc
    digest = await asyncio.to_thread(_validate_zip, data)
    if len(data) != artifact.size_bytes or digest != artifact.content_hash:
        raise AgentException.message(
            "应用源码制品校验失败", status_code=503, error_code="application_source_corrupt"
        )
    return data


@lru_cache(maxsize=1)
def template_manifest() -> dict[str, Any]:
    """登记工程源码及 SDK，不把部署节点选择的沙箱镜像写进工程版本。"""
    descriptor = json.loads((TEMPLATE_ROOT / "manifest.json").read_text(encoding="utf-8"))
    keys = ("template_name", "version_number", "runtime_sdk_version", "toolchain")
    manifest = {key: descriptor[key] for key in keys}
    manifest["protected_files"] = [
        line.strip()
        for line in (TEMPLATE_ROOT / "protected-files.txt").read_text().splitlines()
        if line.strip()
    ]
    if manifest["runtime_sdk_version"] not in SUPPORTED_RUNTIME_SDK_VERSIONS:
        raise AgentException.message("发布模板使用了不支持的 SDK 版本", status_code=503)
    sdk = TEMPLATE_ROOT / "application-runtime-sdk" / manifest["runtime_sdk_version"]
    if not (sdk / "mod.ts").is_file():
        raise AgentException.message("发布模板缺少 SDK 入口", status_code=503)
    toolchain = manifest["toolchain"]
    toolchain["source_sha256"] = hashlib.sha256(template_source()).hexdigest()
    toolchain["sdk_sha256"] = hashlib.sha256(
        sdk_archive(manifest["runtime_sdk_version"])
    ).hexdigest()
    return manifest


def sdk_archive(version: str) -> bytes:
    directory = TEMPLATE_ROOT / "application-runtime-sdk" / version
    return _archive({path.name: path.read_bytes() for path in directory.glob("*.ts")})
