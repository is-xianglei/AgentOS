"""
Redis 与 MinIO 名称及数据字典。

Redis 命名规范：agentos:{部署命名空间}:{业务域}:{业务用途}:...
MinIO 命名规范：agentos-{部署命名空间}-objects/{业务域}/{业务用途}/...

离线查询：uv run python -m core.storage_catalog
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import date
from typing import Any
from uuid import UUID

from core.config import settings

TEAM_STREAM_PREFIX = "team:"


@dataclass(frozen=True)
class StorageName:
    """业务读写与离线查询共用同一份命名模板。"""

    pattern: str
    description: str


RUN_EVENTS = StorageName(
    "run:execution:{run_id}:events",
    "Stream · 回合或队友激活的 SSE 事件流。data 是事件 JSON，含内容增量、工具调用和运行状态。",
)
RUN_PROJECTION = StorageName(
    "run:execution:{run_id}:projection",
    "Hash · 断线恢复快照。state 是 TurnState JSON，含主线、子运行、状态及已折叠的事件序号。",
)
TEAM_EVENTS = StorageName(
    "team:session:{session_id}:events",
    "Stream · 会话的团队通知。data 是 team_activation 或 team_lead_turn JSON，不保存正文。",
)
APPLICATION_SOURCE_GRANT = StorageName(
    "application:source:{version_id}:{user_id}:{artifact_id}",
    "String · 用户上传全量源码后，允许该草稿在一小时内引用此制品。",
)
APPLICATION_BUILD_LOGS = StorageName(
    "application:build:{build_id}:logs",
    "Stream · 应用构建的阶段和命令输出；按构建 ID 隔离，保留期限与 run 事件流一致。",
)
APPLICATION_UI_COMMAND = StorageName(
    "application:session:{session_id}:command:{command_id}",
    "Stream · 主 Agent 页面命令的投递凭据和首个有效回执，保留 5 分钟。",
)
APPLICATION_UI_STATE = StorageName(
    "application:session:{session_id}:input:{input_id}",
    "Hash · 同一发言连续页面命令的最新状态序号和等待中的命令，保留 5 分钟。",
)
MCP_OAUTH_STATE = StorageName(
    "mcp:oauth:state:{digest}",
    "String · MCP 授权回跳的临时上下文 JSON，含敏感校验材料。10 分钟内一次性消费。",
)
RETENTION_LOCK = StorageName(
    "memory:retention:lock",
    "String · 记忆保留清理的跨进程周期锁。值为 1，按清理间隔过期，不主动释放。",
)
RETENTION_CURSOR = StorageName(
    "memory:retention:cursor",
    "String · 记忆保留清理的扫描进度。值为上一批结束的 Space ID，无 TTL。",
)
ONTOLOGY_GENERATION = StorageName(
    "ontology:cache:generation",
    "String · 本体查询缓存的失效计数。写操作提交后递增，无 TTL，缺失视为 0。",
)
ONTOLOGY_CACHE = StorageName(
    "ontology:cache:entry:{kind}:{generation}:{digest}",
    "String · 本体查询结果 JSON。kind 区分查询，失效计数变化后不再命中之前的结果。",
)
REDIS_KEYS = (
    RUN_EVENTS,
    RUN_PROJECTION,
    TEAM_EVENTS,
    APPLICATION_BUILD_LOGS,
    APPLICATION_UI_COMMAND,
    APPLICATION_UI_STATE,
    APPLICATION_SOURCE_GRANT,
    MCP_OAUTH_STATE,
    RETENTION_LOCK,
    RETENTION_CURSOR,
    ONTOLOGY_GENERATION,
    ONTOLOGY_CACHE,
)

# 对象键相对于部署的 MinIO 桶，数据库不存桶名。
ARTIFACT = StorageName(
    "artifact/workspace/{workspace_id}/{artifact_id}",
    "通用附件原件 · 会话上传的文件或图片。元数据见 artifacts，按内容去重，无自动过期。",
)
IMPORT_SOURCE = StorageName(
    "dataset/import/job/{job_id}/source.{extension}",
    "数据集导入原件 · CSV/XLS/XLSX，供预览和入库使用。dataset_import_jobs 导入成功后清理。",
)
DRY_RUN = StorageName(
    "dataset/pipeline/{pipeline_id}/dry-run/{dry_run_id}.json",
    "流水线试运行 JSON · 输出行、执行信息、截断标记和校验摘要。下次试运行替换，发布时复核。",
)
FILE_ASSET = StorageName(
    "dataset/pipeline/{pipeline_id}/file-asset/"
    "{purpose}/{day}/{invocation_id}/{asset_id}.{extension}",
    "流水线文件资产 · n8n 回传的文件。预览初始保留 24 小时，正式执行初始保留 2 小时，"
    "提交或分享后可永久保留，实际期限见 pipeline_file_assets.expires_at。",
)
APPLICATION_SOURCE = StorageName(
    "applications/source/{shard}/{digest}.zip",
    "应用全量源码 ZIP · 按 SHA-256 寻址，模板和应用版本共享制品。",
)
APPLICATION_PREVIEW = StorageName(
    "applications/frontend/{shard}/{digest}.zip",
    "应用构建生成的不可变预览 ZIP · 由预览及正式发布构建引用。",
)
OBJECT_KEYS = (
    ARTIFACT,
    IMPORT_SOURCE,
    DRY_RUN,
    FILE_ASSET,
    APPLICATION_SOURCE,
    APPLICATION_PREVIEW,
)


def redis_prefix() -> str:
    """同一套部署的所有进程共享根前缀。"""
    return f"agentos:{settings.storage_namespace}"


def team_stream_key(session_id: UUID) -> str:
    """供事件存储区分会话团队流和 UUID 标识的运行流。"""
    return f"{TEAM_STREAM_PREFIX}{session_id}"


def memory_retention_keys(key_prefix: str | None = None) -> tuple[str, str]:
    """周期锁和扫描游标共用同一记忆清理前缀。"""
    if key_prefix is not None:
        return f"{key_prefix}:lock", f"{key_prefix}:cursor"
    prefix = redis_prefix()
    return f"{prefix}:{RETENTION_LOCK.pattern}", f"{prefix}:{RETENTION_CURSOR.pattern}"


def ontology_cache_key(kind: str, generation: str, params: tuple[Any, ...]) -> str:
    """查询参数含工作区和搜索词，只把摘要放进键名。"""
    serialized = json.dumps(params, ensure_ascii=False, separators=(",", ":"), default=str)
    digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    suffix = ONTOLOGY_CACHE.pattern.format(kind=kind, generation=generation, digest=digest)
    return f"{redis_prefix()}:{suffix}"


def pipeline_file_asset_key(
    pipeline_id: UUID,
    purpose: str,
    day: date,
    invocation_id: str,
    asset_id: UUID,
    extension: str,
) -> str:
    """流水线回传的文件，按用途、UTC 日期和调用批次组织。"""
    return FILE_ASSET.pattern.format(
        pipeline_id=pipeline_id,
        purpose=purpose,
        day=day.strftime("%Y/%m/%d"),
        invocation_id=invocation_id,
        asset_id=asset_id,
        extension=extension,
    )


def application_preview_key(digest: str) -> str:
    """静态制品按哈希前两位分目录。"""
    return APPLICATION_PREVIEW.pattern.format(shard=digest[:2],digest=digest)
