"""通用附件、数据集导入原件、流水线试运行结果和文件资产的 MinIO 存储。

同步 SDK 在线程中调用。同一部署共用一个桶，按对象路径区分业务用途。
"""

from __future__ import annotations

import asyncio
import io
import logging
import threading
from dataclasses import dataclass
from datetime import datetime
from itertools import islice

from minio import Minio
from minio.error import S3Error

from core.config import settings

logger = logging.getLogger(__name__)

_client: Minio | None = None
_bucket_ready = False
_lock = threading.Lock()


class ObjectStorageUnavailable(RuntimeError):
    """对象存储未配置或不可用。"""


@dataclass(frozen=True)
class StoredObject:
    key: str
    size: int | None
    last_modified: datetime | None


def object_storage_configured() -> bool:
    return all(
        (
            settings.minio_endpoint,
            settings.minio_access_key,
            settings.minio_secret_key,
            settings.minio_bucket,
        )
    )


def _ready_client(*, ensure_bucket: bool = False) -> Minio:
    """写入和替换目录时按需建桶，单个对象的读取和删除不建桶。"""
    global _client, _bucket_ready
    if not settings.minio_endpoint or not object_storage_configured():
        raise ObjectStorageUnavailable("对象存储未配置（AGENTOS_MINIO_*）")
    with _lock:
        if _client is None:
            _client = Minio(
                settings.minio_endpoint,
                access_key=settings.minio_access_key,
                secret_key=settings.minio_secret_key,
                secure=settings.minio_secure,
            )
        if ensure_bucket and not _bucket_ready:
            if not _client.bucket_exists(settings.minio_bucket):
                try:
                    _client.make_bucket(settings.minio_bucket)
                except S3Error as exc:
                    # 其他进程可能在检查后先建好同一个桶。
                    if exc.code != "BucketAlreadyOwnedByYou":
                        raise
            _bucket_ready = True
        return _client


def _wrap(action: str, key: str, exc: Exception) -> ObjectStorageUnavailable:
    logger.warning("对象存储%s失败，键=%s，异常=%s", action, key, type(exc).__name__, exc_info=exc)
    return ObjectStorageUnavailable(f"对象存储{action}失败：{type(exc).__name__}")


def _put(key: str, data: bytes, content_type: str) -> None:
    client = _ready_client(ensure_bucket=True)
    client.put_object(
        settings.minio_bucket, key, io.BytesIO(data), len(data), content_type=content_type
    )


def _get(key: str) -> bytes:
    response = _ready_client().get_object(settings.minio_bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _remove(key: str) -> None:
    _ready_client().remove_object(settings.minio_bucket, key)


def _list_page(prefix: str, start_after: str | None, limit: int) -> list[StoredObject]:
    items = _ready_client().list_objects(
        settings.minio_bucket, prefix=prefix, recursive=True, start_after=start_after
    )
    page = []
    for item in islice(items, limit):
        if not item.object_name:
            raise ObjectStorageUnavailable("对象存储返回了空对象键")
        page.append(StoredObject(item.object_name, item.size, item.last_modified))
    return page


def _remove_prefix(prefix: str) -> None:
    if not prefix.endswith("/") or not prefix.strip("/"):
        raise ObjectStorageUnavailable("批量删除必须指定非空目录前缀")
    client = _ready_client(ensure_bucket=True)
    bucket = settings.minio_bucket
    for item in client.list_objects(bucket, prefix=prefix, recursive=True):
        if not item.object_name:
            raise ObjectStorageUnavailable("对象存储返回了空对象键")
        client.remove_object(bucket, item.object_name)


async def put_object(key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
    try:
        await asyncio.to_thread(_put, key, data, content_type)
    except ObjectStorageUnavailable:
        raise
    except Exception as exc:
        raise _wrap("写入", key, exc) from exc


async def get_object(key: str) -> bytes:
    try:
        return await asyncio.to_thread(_get, key)
    except ObjectStorageUnavailable:
        raise
    except Exception as exc:
        raise _wrap("读取", key, exc) from exc


async def remove_object(key: str) -> None:
    try:
        await asyncio.to_thread(_remove, key)
    except ObjectStorageUnavailable:
        raise
    except Exception as exc:
        raise _wrap("删除", key, exc) from exc


async def list_object_page(
    prefix: str, *, start_after: str | None = None, limit: int = 1000
) -> list[StoredObject]:
    """只枚举指定目录下的一页元数据。满页时用最后一个对象键继续读取。"""
    if not prefix.endswith("/") or not prefix.strip("/"):
        raise ValueError("列举对象必须指定非空目录前缀")
    if not 1 <= limit <= 1000 or (start_after is not None and not start_after.startswith(prefix)):
        raise ValueError("对象分页参数无效")
    try:
        return await asyncio.to_thread(_list_page, prefix, start_after, limit)
    except ObjectStorageUnavailable:
        raise
    except Exception as exc:
        raise _wrap("列举", prefix, exc) from exc


async def remove_prefix(prefix: str) -> None:
    """删除某个前缀下的全部对象（如一条流水线的旧试运行结果）。"""
    try:
        await asyncio.to_thread(_remove_prefix, prefix)
    except ObjectStorageUnavailable:
        raise
    except Exception as exc:
        raise _wrap("删除", prefix, exc) from exc
