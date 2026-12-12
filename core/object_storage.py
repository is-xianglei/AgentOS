"""通用附件、数据集导入原件、流水线试运行结果和文件资产的 MinIO 存储。

同步 SDK 在线程中调用。同一部署共用一个桶，按对象路径区分业务用途。
"""

from __future__ import annotations

import asyncio
import io
import logging
import threading

from minio import Minio
from minio.error import S3Error

from core.config import settings

logger = logging.getLogger(__name__)

_client: Minio | None = None
_bucket_ready = False
_lock = threading.Lock()


class ObjectStorageUnavailable(RuntimeError):
    """对象存储未配置或不可用。"""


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
    if not object_storage_configured():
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


def _remove_prefix(prefix: str) -> None:
    if not prefix.endswith("/") or not prefix.strip("/"):
        raise ObjectStorageUnavailable("批量删除必须指定非空目录前缀")
    client = _ready_client(ensure_bucket=True)
    bucket = settings.minio_bucket
    for item in client.list_objects(bucket, prefix=prefix, recursive=True):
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


async def remove_prefix(prefix: str) -> None:
    """删除某个前缀下的全部对象（如一条流水线的旧试运行结果）。"""
    try:
        await asyncio.to_thread(_remove_prefix, prefix)
    except ObjectStorageUnavailable:
        raise
    except Exception as exc:
        raise _wrap("删除", prefix, exc) from exc
