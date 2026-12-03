"""MinIO 对象存储:数据集导入原始文件、流水线试运行结果、文件资产(console docs/data-integration-plan.html K8)。

只用一个桶(AGENTOS_MINIO_BUCKET),按键前缀分目录。SDK 是同步的,经 asyncio.to_thread 调用,
不阻塞事件循环;首次使用时建桶。四项配置缺一即视为未配置,调用方把 ObjectStorageUnavailable
转成 503,不回落到本地磁盘。日志不输出密钥与完整端点之外的连接信息。
"""

from __future__ import annotations

import asyncio
import io
import logging
import threading
from typing import Any

from core.config import settings

logger = logging.getLogger(__name__)

_client: Any = None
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


def _ready_client() -> Any:
    """线程里调用:懒建客户端并确保桶存在。"""
    global _client, _bucket_ready
    if not object_storage_configured():
        raise ObjectStorageUnavailable("对象存储未配置（AGENTOS_MINIO_*）")
    with _lock:
        if _client is None:
            from minio import Minio

            _client = Minio(
                settings.minio_endpoint,
                access_key=settings.minio_access_key,
                secret_key=settings.minio_secret_key,
                secure=settings.minio_secure,
            )
        if not _bucket_ready:
            if not _client.bucket_exists(settings.minio_bucket):
                _client.make_bucket(settings.minio_bucket)
            _bucket_ready = True
        return _client


def _wrap(action: str, key: str, exc: Exception) -> ObjectStorageUnavailable:
    logger.warning("对象存储%s失败，键=%s，异常=%s", action, key, type(exc).__name__, exc_info=exc)
    return ObjectStorageUnavailable(f"对象存储{action}失败：{type(exc).__name__}")


def _put(key: str, data: bytes, content_type: str) -> None:
    client = _ready_client()
    client.put_object(
        settings.minio_bucket, key, io.BytesIO(data), len(data), content_type=content_type
    )


def _get(key: str) -> bytes:
    client = _ready_client()
    response = client.get_object(settings.minio_bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _remove(key: str) -> None:
    _ready_client().remove_object(settings.minio_bucket, key)


def _remove_prefix(prefix: str) -> None:
    client = _ready_client()
    for item in client.list_objects(settings.minio_bucket, prefix=prefix, recursive=True):
        client.remove_object(settings.minio_bucket, item.object_name)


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
