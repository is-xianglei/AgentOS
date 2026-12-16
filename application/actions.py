"""应用源码包校验与对象存储读写。"""

import asyncio
import hashlib
import io
import stat
import zipfile
import zlib
from dataclasses import dataclass
from pathlib import PurePosixPath
from uuid import UUID

from application.models import ApplicationArtifactRecord
from core import object_storage
from core.errors import AgentException
from core.storage_names import APPLICATION_SOURCE

MAX_SOURCE_BYTES = 32 * 1024 * 1024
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


async def validate_source(workspace_id: UUID, data: bytes) -> SourceArchive:
    digest = await asyncio.to_thread(_validate_zip, data)
    key = APPLICATION_SOURCE.pattern.format(workspace_id=workspace_id, digest=digest)
    return SourceArchive(digest=digest, size=len(data), key=key)


async def store_source(source: SourceArchive, data: bytes) -> None:
    try:
        await object_storage.put_object(source.key, data, "application/zip")
    except object_storage.ObjectStorageUnavailable as exc:
        raise AgentException.message(
            "应用源码存储暂不可用", status_code=503, error_code="application_storage_unavailable"
        ) from exc


def validate_protected_source(data: bytes, protected_files: tuple[str, ...] | list[str]) -> None:
    """拒绝外部源码包携带平台管理路径，避免绕开 Agent 文件工具保护。"""
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            protected = {PurePosixPath(path) for path in protected_files}
            for item in archive.infolist():
                name = item.orig_filename.rstrip("/")
                path = PurePosixPath(name)
                if any(
                    path == protected_path
                    or path in protected_path.parents
                    or protected_path in path.parents
                    for protected_path in protected
                ):
                    raise AgentException.message(
                        "应用源码包含系统模板管理的文件",
                        {"path": name},
                        status_code=422,
                        error_code="application_file_protected",
                    )
    except zipfile.BadZipFile as exc:
        raise AgentException.message("无法读取源码 ZIP", status_code=422) from exc


async def read_source(workspace_id: UUID, artifact: ApplicationArtifactRecord) -> bytes:
    """读取并校验已登记源码制品的长度和内容哈希。"""
    expected_key = APPLICATION_SOURCE.pattern.format(
        workspace_id=workspace_id,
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
