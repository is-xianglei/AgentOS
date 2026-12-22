"""流水线文件资产的动作层（docs/data-integration-design.html N4，照参考 file_assets）。

上传令牌是 15 分钟有效的 HS256 JWT（JWT 密钥签名），由调用 n8n 的一方签发；匿名分享令牌存哈希与 Fernet
密文（密钥与人工数据集分享相同）。文件按流水线和调用批次存入 MinIO。
"""

import asyncio
import contextlib
import hashlib
import logging
import secrets
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import PurePath
from typing import Any
from uuid import UUID

import jwt
from sqlalchemy.ext.asyncio import AsyncSession

from core import object_storage
from core.config import settings
from core.object_storage import ObjectStorageUnavailable
from core.storage_names import pipeline_file_asset_key
from database.engine import AsyncSessionLocal
from dataset.actions import share_cipher, token_hash
from dataset.assets import service as asset_scripts
from dataset.assets.service import AssetView, UploadScope
from dataset.service import dataset_error

logger = logging.getLogger(__name__)

FILE_REF_TYPE = "file_ref"
MAX_UPLOAD_BYTES = 100 * 1024 * 1024
TOKEN_MINUTES = 15
ALLOWED_EXTENSIONS = frozenset(
    ["csv", "xlsx", "xls", "json", "xml", "pdf", "docx", "doc", "pptx", "ppt", "md", "txt", "png", "jpg", "jpeg", "gif", "webp", "svg", "zip", "gz", "tar"]
)
CLEANUP_SECONDS = 300
_TOKEN_TYPE = "pipeline-file-upload"
_CLAIMS = ("workspace_id", "pipeline_id", "workflow_id", "invocation_id", "purpose")
_cleanup_task: asyncio.Task[None] | None = None


# ------------------------------------------------------------------ 令牌与规范 file_ref


def issue_upload_token(scope: UploadScope) -> str:
    now = datetime.now(UTC)
    claims = {
        "typ": _TOKEN_TYPE,
        "workspace_id": str(scope.workspace_id),
        "pipeline_id": str(scope.pipeline_id),
        "workflow_id": scope.workflow_id,
        "invocation_id": scope.invocation_id,
        "purpose": scope.purpose,
        "owner_id": str(scope.owner_user_id) if scope.owner_user_id else None,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=TOKEN_MINUTES)).timestamp()),
        "jti": uuid.uuid4().hex,
    }
    return jwt.encode(claims, settings.jwt_secret_key, algorithm="HS256")


def verify_upload_token(token: str) -> UploadScope:
    try:
        claims = jwt.decode(token, settings.jwt_secret_key, algorithms=["HS256"])
    except jwt.PyJWTError as exc:
        raise dataset_error("validation_failed", "文件上传令牌无效或已过期") from exc
    if claims.get("typ") != _TOKEN_TYPE:
        raise dataset_error("validation_failed", "令牌不是有效的流水线文件上传令牌")
    if claims.get("purpose") not in ("preview", "run"):
        raise dataset_error("validation_failed", "文件上传令牌用途无效")
    for key in _CLAIMS:
        if claims.get(key) in (None, ""):
            raise dataset_error("validation_failed", f"文件上传令牌字段 {key} 无效")
    try:
        owner_id = claims.get("owner_id")
        return UploadScope(
            workspace_id=UUID(claims["workspace_id"]),
            pipeline_id=UUID(claims["pipeline_id"]),
            workflow_id=str(claims["workflow_id"]),
            invocation_id=str(claims["invocation_id"]),
            purpose=str(claims["purpose"]),
            owner_user_id=UUID(owner_id) if owner_id is not None else None,
        )
    except (AttributeError, TypeError, ValueError) as exc:
        raise dataset_error("validation_failed", "文件上传令牌包含无效 ID") from exc


def file_gateway(scope: UploadScope) -> dict[str, Any] | None:
    """调 n8n 时下发的上传入口；没配置网关地址时不下发（N4）。"""
    url = (settings.pipeline_file_gateway_url or "").strip()
    if not url:
        return None
    return {
        "contract_version": 1,
        "upload_url": url,
        "token": issue_upload_token(scope),
        "invocation_id": scope.invocation_id,
        "purpose": scope.purpose,
        "max_bytes": MAX_UPLOAD_BYTES,
    }


def _reveal(view: AssetView) -> str | None:
    if not view.share_active or not view.share_token_encrypted:
        return None
    try:
        token = share_cipher().decrypt(view.share_token_encrypted.encode("ascii")).decode("utf-8")
    except Exception:  # noqa: BLE001  密钥轮换或密文损坏：不回显
        return None
    return token if secrets.compare_digest(token_hash(token), view.share_token_hash or "") else None


def file_ref(view: AssetView, share_token: str | None = None) -> dict[str, Any]:
    """规范 file_ref；地址都是相对路径，前端补全来源（N4）。"""
    token = share_token if share_token is not None else _reveal(view)
    return {
        "$type": FILE_REF_TYPE,
        "id": str(view.id),
        "name": view.name,
        "size": view.size,
        "content_type": view.content_type,
        "sha256": view.sha256,
        "download_url": f"/api/file-assets/{view.id}/download",
        "authenticated_url": f"/file-assets/{view.id}/download",
        "share_url": f"/api/public/file-assets/{token}/download" if token else None,
    }


def share_view(view: AssetView) -> dict[str, Any]:
    token = _reveal(view)
    return {
        "asset_id": str(view.id),
        "enabled": view.share_active,
        "recoverable": token is not None,
        "token": token,
        "share_url": f"/api/public/file-assets/{token}/download" if token else None,
        "permanent": view.expires_at is None,
        "expires_at": view.expires_at,
        "created_at": view.share_created_at,
        "revoked_at": view.share_revoked_at,
    }


def _new_share() -> tuple[str, str, str]:
    token = secrets.token_urlsafe(32)
    encrypted = share_cipher().encrypt(token.encode("utf-8")).decode("ascii")
    return token, token_hash(token), encrypted


# ------------------------------------------------------------------ 上传、下载、分享


def _extension(name: str) -> str:
    base = PurePath(name or "").name
    return base.rsplit(".", 1)[-1].lower() if "." in base else ""


async def upload(db: AsyncSession,
    authorization: str | None,
    *,
    filename: str,
    content_type: str,
    data: bytes,
    idempotency_key: str,
) -> dict[str, Any]:
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise dataset_error("file_upload_unauthorized", "缺少文件上传令牌")
    scope = verify_upload_token(token.strip())
    key = idempotency_key.strip()
    if not key or len(key) > 200:
        raise dataset_error("validation_failed", "idempotency_key 必填且不能超过 200 个字符")
    extension = _extension(filename)
    if extension not in ALLOWED_EXTENSIONS:
        raise dataset_error(
            "validation_failed",
            f"不允许上传 .{extension or '无扩展名'} 文件；允许类型：{','.join(sorted(ALLOWED_EXTENSIONS))}",
        )
    if len(data) > MAX_UPLOAD_BYTES:
        raise dataset_error(
            "validation_failed", f"附件超过 {MAX_UPLOAD_BYTES // 1024 // 1024} MB 上限"
        )
    if not data:
        raise dataset_error("validation_failed", "不能上传空文件")
    await asset_scripts.check_upload_scope(db, scope)
    digest = hashlib.sha256(data).hexdigest()
    existing = await asset_scripts.find_existing_upload(db, scope, key, digest)
    if existing is not None:
        return file_ref(existing, share_token="")
    asset_id = uuid.uuid7()
    object_key = pipeline_file_asset_key(
        scope.pipeline_id,
        scope.purpose,
        datetime.now(UTC).date(),
        scope.invocation_id,
        asset_id,
        extension,
    )
    try:
        await object_storage.put_object(
            object_key, data, content_type or "application/octet-stream"
        )
    except ObjectStorageUnavailable as exc:
        raise dataset_error("object_storage_unavailable", "附件存储暂时不可用") from exc
    try:
        view = await asset_scripts.create_file_asset(
            db,
            scope,
            asset_id,
            key,
            PurePath(filename).name or f"file.{extension}",
            object_key,
            len(data),
            content_type or "application/octet-stream",
            digest,
        )
    except BaseException:
        with contextlib.suppress(ObjectStorageUnavailable):
            await object_storage.remove_object(object_key)
        raise
    return file_ref(view, share_token="")


async def _read_bytes(view: AssetView) -> bytes:
    try:
        return await object_storage.get_object(view.object_key or "")
    except ObjectStorageUnavailable as exc:
        raise dataset_error("object_storage_unavailable", "附件存储暂时不可用") from exc


async def download(db: AsyncSession,
    workspace_id: UUID, asset_id: UUID
) -> tuple[bytes, AssetView]:
    view = await asset_scripts.read_file_asset(db, workspace_id, asset_id)
    return await _read_bytes(view), view


async def public_download(db: AsyncSession, token: str) -> tuple[bytes, AssetView]:
    view = await asset_scripts.read_shared_asset(db, token_hash(token))
    try:
        return await object_storage.get_object(view.object_key or ""), view
    except ObjectStorageUnavailable as exc:
        raise dataset_error("file_asset_not_found", "分享附件不存在或已失效") from exc


async def share(db: AsyncSession,
    workspace_id: UUID, user_id: UUID, asset_id: UUID, regenerate: bool
) -> dict[str, Any]:
    _, hashed, encrypted = _new_share()
    view = await asset_scripts.share_file_asset(
        db,
        workspace_id,
        user_id,
        asset_id,
        hashed,
        encrypted,
        regenerate,
    )
    return share_view(view)


# ------------------------------------------------------------------ 执行结果里的 file_ref


def collect_ref_ids(value: Any, found: set[UUID]) -> None:
    if isinstance(value, dict):
        if value.get("$type") == FILE_REF_TYPE and value.get("id"):
            try:
                found.add(UUID(str(value["id"])))
            except ValueError as exc:
                raise dataset_error("validation_failed", "file_ref 的 ID 必须是 UUID") from exc
            return
        for child in value.values():
            collect_ref_ids(child, found)
    elif isinstance(value, list):
        for child in value:
            collect_ref_ids(child, found)


def _replace_refs(value: Any, refs: dict[UUID, dict[str, Any]]) -> Any:
    if isinstance(value, dict):
        if value.get("$type") == FILE_REF_TYPE and value.get("id"):
            replacement = refs.get(UUID(str(value["id"])))
            if replacement is not None:
                return replacement
        return {key: _replace_refs(child, refs) for key, child in value.items()}
    if isinstance(value, list):
        return [_replace_refs(child, refs) for child in value]
    return value


async def _delete_objects(keys: Sequence[str]) -> None:
    for key in keys:
        try:
            await object_storage.remove_object(key)
        except ObjectStorageUnavailable:
            logger.warning("删除附件对象失败，对象键=%s", key)


async def keep_preview_refs(db: AsyncSession,
    workspace_id: UUID,
    pipeline_id: UUID,
    invocation_id: str,
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """预览成功：核对输出引用的文件、签发匿名分享并替换为规范 file_ref，没被引用的上传删除。"""
    ids: set[UUID] = set()
    collect_ref_ids(rows, ids)
    views = (
        await asset_scripts.check_file_refs(
            db, workspace_id, pipeline_id, invocation_id, sorted(ids)
        )
        if ids
        else []
    )
    tokens: dict[UUID, str] = {}
    shares: dict[UUID, tuple[str, str]] = {}
    for view in views:
        token, hashed, encrypted = _new_share()
        tokens[view.id] = token
        shares[view.id] = (hashed, encrypted)
    keys = await asset_scripts.keep_preview_files(db, pipeline_id, invocation_id, shares)
    await _delete_objects(keys)
    refs = {view.id: file_ref(view, share_token=tokens[view.id]) for view in views}
    return _replace_refs(rows, refs) if refs else rows


async def resolve_run_refs(db: AsyncSession,
    workspace_id: UUID,
    pipeline_id: UUID,
    invocation_id: str,
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[UUID]]:
    """正式运行：核对输出引用的文件并换成规范 file_ref（不签发匿名分享），入湖成功时再提交。"""
    ids: set[UUID] = set()
    collect_ref_ids(rows, ids)
    if not ids:
        return rows, []
    views = await asset_scripts.check_file_refs(
        db, workspace_id, pipeline_id, invocation_id, sorted(ids)
    )
    refs = {view.id: file_ref(view, share_token="") for view in views}
    return _replace_refs(rows, refs), sorted(ids)


async def delete_objects(keys: Sequence[str]) -> None:
    await _delete_objects(keys)


async def abandon_refs(db: AsyncSession, pipeline_id: UUID, invocation_id: str) -> None:
    keys = await asset_scripts.abandon_files(db, pipeline_id, invocation_id)
    await _delete_objects(keys)


# ------------------------------------------------------------------ 过期清理


async def cleanup_once(db: AsyncSession, limit: int = 200) -> int:
    keys = await asset_scripts.expire_files(db, limit)
    await _delete_objects(keys)
    return len(keys)


async def _cleanup_loop() -> None:
    while True:
        try:
            async with AsyncSessionLocal() as db:
                await cleanup_once(db)
                await db.commit()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("清理过期附件失败")
        await asyncio.sleep(CLEANUP_SECONDS)


def start_file_cleanup() -> None:
    global _cleanup_task
    if _cleanup_task is None:
        _cleanup_task = asyncio.create_task(_cleanup_loop(), name="pipeline-file-cleanup")


async def stop_file_cleanup() -> None:
    global _cleanup_task
    task, _cleanup_task = _cleanup_task, None
    if task is not None:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
