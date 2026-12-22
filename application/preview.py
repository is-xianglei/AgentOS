"""应用静态预览制品的授权查询与安全读取。"""

import asyncio
import hashlib
import io
import mimetypes
import stat
import time
import zipfile
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import PurePosixPath
from uuid import UUID

import jwt
from sqlalchemy.ext.asyncio import AsyncSession

from application.repository import ApplicationRepository
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core import object_storage
from core.config import settings
from core.errors import AgentException
from core.storage_names import application_preview_key

MAX_PREVIEW_BYTES = 32 * 1024 * 1024
_MAX_EXPANDED_BYTES = 128 * 1024 * 1024
_MAX_FILES = 10_000
_ALLOWED_COMPRESSION = {zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED}
_PREVIEW_CONTENT_TYPES = {
    ".css": "text/css",
    ".html": "text/html",
    ".js": "text/javascript",
    ".mjs": "text/javascript",
    ".svg": "image/svg+xml",
    ".wasm": "application/wasm",
}
PREVIEW_TICKET_TTL_SECONDS = 300
_PREVIEW_TICKET_ISSUER = "agentos-application-preview"
_PREVIEW_TICKET_AUDIENCE = "application-preview"


@dataclass(frozen=True)
class PreviewArtifact:
    """已授权构建预览制品的最小元数据，不包含沙箱地址或凭据。"""

    application_id: UUID
    workspace_id: UUID
    build_id: UUID
    artifact_id: UUID
    storage_key: str
    size_bytes: int
    content_hash: str
    entrypoint: str
    published: bool = False


@dataclass(frozen=True)
class PreviewFile:
    """从不可变预览包读取的单个静态文件。"""

    content: bytes
    content_type: str
    used_entrypoint_fallback: bool = False


@dataclass(frozen=True)
class PreviewTicket:
    """限定到单个应用构建、用户和工作区的短时预览凭据。"""

    user_id: UUID
    workspace_id: UUID
    application_id: UUID
    build_id: UUID
    artifact_id: UUID
    expires_at: datetime
    published: bool = False


def _is_relative_path(path: str) -> bool:
    if any(part in {"", ".", "..", ".git", "node_modules"} for part in path.split("/")):
        return False
    return "\\" not in path and ":" not in path and path.isprintable()


def _validated_member_names(archive: zipfile.ZipFile) -> set[str]:
    entries = archive.infolist()
    if len(entries) > _MAX_FILES or sum(item.file_size for item in entries) > _MAX_EXPANDED_BYTES:
        raise AgentException.message("预览 ZIP 解压后超过大小或文件数量限制", status_code=422)

    paths: set[str] = set()
    files: set[str] = set()
    for item in entries:
        is_directory = item.is_dir()
        name = item.orig_filename.removesuffix("/") if is_directory else item.orig_filename
        file_type = stat.S_IFMT(item.external_attr >> 16)
        expected_type = stat.S_IFDIR if is_directory else stat.S_IFREG
        if (
            not _is_relative_path(name)
            or name in paths
            or item.flag_bits & 1
            or item.compress_type not in _ALLOWED_COMPRESSION
            or file_type not in {0, expected_type}
        ):
            raise AgentException.message("预览 ZIP 包含不支持的文件或路径", status_code=422)
        paths.add(name)
        if not is_directory:
            files.add(name)

    if any(
        parent.as_posix() in files
        for name in paths
        for parent in PurePosixPath(name).parents
        if parent.as_posix() != "."
    ):
        raise AgentException.message("预览 ZIP 的文件与目录路径冲突", status_code=422)
    return files


def _validate_preview_archive(data: bytes) -> None:
    if not data or len(data) > MAX_PREVIEW_BYTES:
        raise AgentException.message("预览 ZIP 为空或超过 32 MiB", status_code=413)
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            files = _validated_member_names(archive)
            if "index.html" not in files or archive.getinfo("index.html").file_size == 0:
                raise AgentException.message(
                    "预览 ZIP 根目录缺少有效的 index.html", status_code=422
                )
            if archive.testzip() is not None:
                raise AgentException.message("预览 ZIP 内容校验失败", status_code=422)
    except (zipfile.BadZipFile, NotImplementedError, OSError, EOFError, zlib.error) as exc:
        raise AgentException.message("无法读取预览 ZIP", status_code=422) from exc


async def validate_preview_archive(data: bytes) -> str:
    """校验完整静态产物包并返回 SHA-256，供构建 Worker 上传时使用。"""
    await asyncio.to_thread(_validate_preview_archive, data)
    return hashlib.sha256(data).hexdigest()


async def authorize_preview_access(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    application_id: UUID,
    build_id: UUID,
    *,
    published: bool = False,
    reserve: bool = False,
) -> PreviewArtifact:
    """开发预览仅限开发者，正式运行只认该版本冻结的成功构建。"""
    repository = ApplicationRepository(db)
    if published:
        application = await repository.get_visible(workspace_id, user_id, application_id)
    else:
        application = await repository.get_development_target(workspace_id, user_id, application_id)
    if application is None:
        raise AgentException.message(
            "应用不存在或无权访问", status_code=404, error_code="application_not_found"
        )

    if reserve and not published:
        await repository.retain_preview(application_id, build_id)
    build = await repository.get_build(application_id, build_id)
    if build is None:
        raise AgentException.message(
            "应用构建不存在", status_code=404, error_code="application_build_not_found"
        )
    if build.status != "succeeded" or build.output_artifact_id is None:
        raise AgentException.message(
            "应用构建尚未生成可预览制品",
            status_code=409,
            error_code="application_preview_not_ready",
        )

    if published:
        version = await repository.get_version(application_id, build.application_version_id)
        if version is None or version.version_type != "release" or version.build_id != build.id:
            raise AgentException.message("正式版本构建不存在", status_code=404)
    artifact = await repository.get_artifact(build.output_artifact_id, kind="frontend")
    if artifact is None:
        raise AgentException.message(
            "应用预览制品不存在", status_code=404, error_code="application_preview_not_found"
        )
    if not 0 < artifact.size_bytes <= MAX_PREVIEW_BYTES or artifact.entrypoint != "index.html":
        raise AgentException.message(
            "应用预览制品元数据无效", status_code=422, error_code="application_preview_invalid"
        )
    expected_storage_key = application_preview_key(artifact.content_hash)
    if artifact.storage_key != expected_storage_key or len(artifact.content_hash) != 64:
        raise AgentException.message(
            "应用预览制品元数据无效", status_code=422, error_code="application_preview_invalid"
        )
    try:
        int(artifact.content_hash, 16)
    except ValueError as exc:
        raise AgentException.message(
            "应用预览制品元数据无效", status_code=422, error_code="application_preview_invalid"
        ) from exc
    return PreviewArtifact(
        application_id=application_id,
        workspace_id=workspace_id,
        build_id=build_id,
        artifact_id=artifact.id,
        storage_key=artifact.storage_key,
        size_bytes=artifact.size_bytes,
        content_hash=artifact.content_hash,
        entrypoint=artifact.entrypoint,
        published=published,
    )


def issue_preview_ticket(artifact: PreviewArtifact, user_id: UUID) -> tuple[str, datetime]:
    """签发只授权读取一个构建预览的短时签名票据。"""
    now = int(time.time())
    expires_at = datetime.fromtimestamp(now + PREVIEW_TICKET_TTL_SECONDS, UTC)
    claims = {
        "iss": _PREVIEW_TICKET_ISSUER,
        "aud": _PREVIEW_TICKET_AUDIENCE,
        "typ": "application_preview",
        "sub": str(user_id),
        "workspace_id": str(artifact.workspace_id),
        "application_id": str(artifact.application_id),
        "build_id": str(artifact.build_id),
        "artifact_id": str(artifact.artifact_id),
        "published": artifact.published,
        "iat": now,
        "exp": int(expires_at.timestamp()),
    }
    ticket = jwt.encode(claims, settings.jwt_secret_key, algorithm=settings.jwt_algorithm)
    return ticket, expires_at


def read_preview_ticket(ticket: str) -> PreviewTicket:
    """验证预览票据签名、用途、有效期和所有权作用域。"""
    try:
        claims = jwt.decode(
            ticket,
            settings.jwt_secret_key,
            algorithms=[settings.jwt_algorithm],
            audience=_PREVIEW_TICKET_AUDIENCE,
            issuer=_PREVIEW_TICKET_ISSUER,
            options={"require": ["exp", "iat", "sub", "typ"]},
        )
    except jwt.InvalidTokenError as exc:
        raise AgentException.message(
            "预览链接无效或已过期",
            status_code=404,
            error_code="application_preview_ticket_invalid",
        ) from exc

    if claims.get("typ") != "application_preview":
        raise AgentException.message(
            "预览链接无效或已过期",
            status_code=404,
            error_code="application_preview_ticket_invalid",
        )
    try:
        user_id = UUID(claims["sub"])
        workspace_id = UUID(claims["workspace_id"])
        application_id = UUID(claims["application_id"])
        build_id = UUID(claims["build_id"])
        artifact_id = UUID(claims["artifact_id"])
        expires_at = datetime.fromtimestamp(claims["exp"], UTC)
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as exc:
        raise AgentException.message(
            "预览链接无效或已过期",
            status_code=404,
            error_code="application_preview_ticket_invalid",
        ) from exc
    return PreviewTicket(
        user_id=user_id,
        workspace_id=workspace_id,
        application_id=application_id,
        build_id=build_id,
        artifact_id=artifact_id,
        expires_at=expires_at,
        published=claims.get("published") is True,
    )


async def resolve_preview_ticket(db: AsyncSession, ticket: str) -> PreviewArtifact:
    """每次静态文件请求都重查用户、工作区成员资格和对应的应用访问权限。"""
    from auth import service as auth_service

    claims = read_preview_ticket(ticket)
    try:
        await auth_service.authenticate(db, claims.user_id)
        await AuthorizationService(db).require(
            claims.workspace_id, claims.user_id, Permission.APPLICATION_READ
        )
        artifact = await authorize_preview_access(
            db,
            claims.workspace_id,
            claims.user_id,
            claims.application_id,
            claims.build_id,
            published=claims.published,
        )
    except AgentException as exc:
        raise AgentException.message(
            "预览链接无效或已过期",
            status_code=404,
            error_code="application_preview_ticket_invalid",
        ) from exc
    if artifact.artifact_id != claims.artifact_id:
        raise AgentException.message(
            "预览链接无效或已过期",
            status_code=404,
            error_code="application_preview_ticket_invalid",
        )
    return artifact


def _read_preview_member(data: bytes, path: str, expected_hash: str) -> PreviewFile:
    if hashlib.sha256(data).hexdigest() != expected_hash:
        raise AgentException.message("应用预览制品校验失败", status_code=503)
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            files = _validated_member_names(archive)
            if path not in files:
                raise AgentException.message(
                    "预览文件不存在",
                    status_code=404,
                    error_code="application_preview_file_not_found",
                )
            content = archive.read(path)
    except (zipfile.BadZipFile, NotImplementedError, OSError, EOFError, zlib.error) as exc:
        raise AgentException.message("无法读取应用预览文件", status_code=503) from exc
    content_type = _PREVIEW_CONTENT_TYPES.get(PurePosixPath(path).suffix.lower())
    if content_type is None:
        content_type, _ = mimetypes.guess_file_type(path)
    return PreviewFile(content=content, content_type=content_type or "application/octet-stream")


async def read_preview_member(
    artifact: PreviewArtifact,
    path: str,
    *,
    fallback_to_entrypoint: bool = False,
) -> PreviewFile:
    """经后端从对象存储读取 ZIP 成员，浏览器不接触 MinIO 地址或凭据。"""
    path = path.rstrip("/")
    if not path:
        path = artifact.entrypoint
    if not _is_relative_path(path):
        raise AgentException.message("预览文件路径不合法", status_code=400)
    try:
        data = await object_storage.get_object(artifact.storage_key)
    except object_storage.ObjectStorageUnavailable as exc:
        raise AgentException.message(
            "应用预览存储暂不可用",
            status_code=503,
            error_code="application_storage_unavailable",
        ) from exc
    if len(data) != artifact.size_bytes:
        raise AgentException.message("应用预览制品大小校验失败", status_code=503)
    try:
        return await asyncio.to_thread(_read_preview_member, data, path, artifact.content_hash)
    except AgentException as exc:
        if (
            not fallback_to_entrypoint
            or exc.error_code != "application_preview_file_not_found"
            or PurePosixPath(path).suffix
        ):
            raise
        entrypoint_file = await asyncio.to_thread(
            _read_preview_member, data, artifact.entrypoint, artifact.content_hash
        )
        return PreviewFile(
            content=entrypoint_file.content,
            content_type=entrypoint_file.content_type,
            used_entrypoint_fallback=True,
        )


__all__ = [
    "PreviewArtifact",
    "PreviewFile",
    "PreviewTicket",
    "authorize_preview_access",
    "issue_preview_ticket",
    "read_preview_member",
    "read_preview_ticket",
    "resolve_preview_ticket",
    "validate_preview_archive",
]
