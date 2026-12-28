"""本体建模域的动作层：Redis 统计缓存、试跑编排、发布与删除的提交后处理、哨兵 Skill 导出。

写操作提交后递增缓存失效计数，之前的结果随 TTL 过期；Redis 出错时直接查库，不影响结果。
"""

import asyncio
import io
import json
import logging
import zipfile
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from core.storage_names import ONTOLOGY_GENERATION, ontology_cache_key, redis_prefix
from dataset.actions import decode_parquet
from dataset.rows import typed_row
from ontology import service as ontology_scripts
from ontology import trial as trial_scripts
from ontology.projection import ProjectionDataset
from ontology.release import PromoteOutcome, PromoteRequestValues, promote_version
from ontology.schemas import OntologyImportResult, TrialRunItem, VersionNodeItem
from ontology.service import OntologyService
from ontology.workspace import read_sentinel_export
from ontology_runtime.service import OntologyRuntimeService

logger = logging.getLogger(__name__)

_redis: Any = None
_redis_failed_at: float = 0.0


def _cache_enabled() -> bool:
    return (
        settings.ontology_cache_enabled
        and not settings.disable_redis_events
        and bool(settings.redis_url)
    )


def _client() -> Any:
    global _redis
    if _redis is None:
        from core.redis_client import build_redis_clients

        _redis = build_redis_clients(block_ms=1000).command
    return _redis


async def _generation(client: Any) -> str:
    value = await client.get(f"{redis_prefix()}:{ONTOLOGY_GENERATION.pattern}")
    return str(value or 0)


async def cached[T](
    kind: str,
    params: tuple[Any, ...],
    ttl: int,
    load: Callable[[], Awaitable[T]],
    model: type[T] | None = None,
) -> T:
    """读缓存，未命中时 load 并写回；Redis 不可用时直接 load。"""
    global _redis_failed_at
    loop = asyncio.get_running_loop()
    if not _cache_enabled() or loop.time() - _redis_failed_at < 30:
        return await load()
    try:
        client = _client()
        generation = await _generation(client)
        key = ontology_cache_key(kind, generation, params)
        raw = await client.get(key)
        if raw is not None:
            data = json.loads(raw)
            if model is not None and issubclass(model, BaseModel):
                return model.model_validate(data)
            return data  # type: ignore[no-any-return]
    except Exception as exc:  # noqa: BLE001  缓存只是加速，Redis 故障时退回直接查库
        _redis_failed_at = loop.time()
        logger.warning("本体缓存读取失败，改为直接查库：%s", type(exc).__name__)
        return await load()
    value = await load()
    try:
        payload = value.model_dump(mode="json") if isinstance(value, BaseModel) else value
        await client.set(key, json.dumps(payload, default=str, ensure_ascii=False), ex=ttl)
    except Exception as exc:  # noqa: BLE001
        _redis_failed_at = loop.time()
        logger.warning("本体缓存写入失败：%s", type(exc).__name__)
    return value


async def invalidate() -> None:
    """提交后递增失效计数，让后续读取不再命中提交前的查询结果。"""
    global _redis_failed_at
    if not _cache_enabled():
        return
    try:
        await _client().incr(f"{redis_prefix()}:{ONTOLOGY_GENERATION.pattern}")
    except Exception as exc:  # noqa: BLE001
        _redis_failed_at = asyncio.get_running_loop().time()
        logger.warning("本体缓存失效失败：%s", type(exc).__name__)


async def close_cache() -> None:
    global _redis
    client, _redis = _redis, None
    if client is not None:
        await client.aclose()


# ------------------------------------------------------------------ 试跑


async def run_trial(db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    version_id: UUID,
    actor_user_id: UUID,
) -> TrialRunItem:
    """在请求内同步执行试跑并返回终态；任一步失败都把试跑置为 failed，不留 running。"""
    ticket = await trial_scripts.begin_trial(
        db, workspace_id, ontology_id, version_id, actor_user_id
    )
    try:
        contents = await trial_scripts.read_trial_datasets(db, workspace_id, ticket.pins)
        datasets: dict[UUID, ProjectionDataset] = {}
        for content in contents:
            rows = content.rows if content.rows is not None else tuple(decode_parquet(content.blob))
            if len(rows) > settings.ontology_max_rows_per_dataset:
                raise RuntimeError(f"数据集 {content.name} 超过单次试跑的行数上限")
            datasets[content.dataset_id] = ProjectionDataset(
                id=content.dataset_id,
                kind=content.kind,
                version_id=content.version_id,
                rows=tuple(typed_row(row, content.columns) for row in rows),
                primary_key=content.primary_key,
            )
        outcome = await asyncio.to_thread(
            trial_scripts.compute_trial, ticket, datasets, datetime.now(UTC)
        )
        result = await trial_scripts.finish_trial(
            db, ticket.trial_id, ticket.claim_token, outcome
        )
    except Exception as exc:
        logger.exception("试跑执行失败，试跑ID=%s", ticket.trial_id)
        await trial_scripts.fail_trial(
            db,
            ticket.trial_id,
            ticket.claim_token,
            f"{type(exc).__name__}: {exc}",
        )
        await invalidate()
        if isinstance(exc, AgentException):
            raise
        return await trial_scripts.read_trial(
            db, workspace_id, ontology_id, version_id, ticket.trial_id
        )
    except BaseException:
        # 取消：网关照常跑完这次写，试跑不会停在 running。
        await trial_scripts.fail_trial(db, ticket.trial_id, ticket.claim_token, "试跑被取消")
        raise
    await invalidate()
    return result


# ------------------------------------------------------------------ 导入、发布与删除


async def import_ontology(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, package: dict[str, Any]
) -> OntologyImportResult:
    """先原子提交 PostgreSQL 的全部内容，再刷新缓存和可重建的图投影。"""
    result = await ontology_scripts.import_ontology(db, workspace_id, actor_user_id, package)
    await db.commit()
    await invalidate()
    if result.ontology.projection_status == "projecting":
        from ontology_runtime.graph.actions import rebuild_projection

        status = await rebuild_projection(db, result.ontology.id)
        result.ontology.projection_status = status
    return result


async def promote(db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    version_id: UUID,
    actor_user_id: UUID,
    values: PromoteRequestValues,
) -> VersionNodeItem:
    outcome: PromoteOutcome = await promote_version(
        db, workspace_id, ontology_id, version_id, actor_user_id, values
    )
    await invalidate()
    from ontology_runtime.graph.actions import rebuild_projection

    if outcome.needs_projection:
        await rebuild_projection(db, outcome.ontology_id)
    return outcome.node


async def remove_ontology(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> None:
    from ontology_runtime.graph.actions import drop_projection

    record = await OntologyService(db).soft_delete(workspace_id, ontology_id)
    await OntologyRuntimeService(db).purge_ontology(record.id)
    await invalidate()
    await drop_projection(ontology_id)


# ------------------------------------------------------------------ 哨兵 Skill 导出


def _skill_markdown(data: dict[str, Any]) -> str:
    sentinel = data["sentinel"]
    types = data["object_types"]
    actions = data["actions"]
    name = str(sentinel.get("name") or "sentinel")
    description = str(sentinel.get("description") or sentinel.get("display_name") or name).replace(
        "\n", " "
    )
    lines = [
        "---",
        f"name: {name}",
        f"description: {description}",
        "---",
        "",
        f"# {sentinel.get('display_name') or name}",
        "",
        f"来源本体：{data['ontology']['name']} {data['ontology']['version']}",
        "",
        "## 绑定范围",
        "",
    ]
    for binding in sentinel.get("bindings") or []:
        filter_text = f"（过滤：`{binding.get('filter')}`）" if binding.get("filter") else ""
        lines.append(
            f"- `{binding.get('alias')}`：{types.get(str(binding.get('object_type_id')), binding.get('object_type_id'))}{filter_text}"
        )
    lines += [
        "",
        "## 判定条件",
        "",
        "```",
        str(sentinel.get("condition") or "（见 references/sentinel-definition.json）"),
        "```",
        "",
        "## 处置动作",
        "",
    ]
    action_ids = sentinel.get("action_ids") or []
    lines += [f"- {actions.get(str(item), item)}" for item in action_ids] or [
        "- 仅记录，不执行动作"
    ]
    interval = int(sentinel.get("scan_interval_seconds") or 0)
    trigger = (
        f"每 {max(1, interval // 60)} 分钟扫描" if sentinel.get("on_schedule") else "数据变化时"
    )
    lines += ["", f"触发方式：{trigger}；当前状态：{sentinel.get('status')}", ""]
    lines += ["完整定义见 references/sentinel-definition.json。", ""]
    return "\n".join(lines)


async def export_sentinel_skill(db: AsyncSession,
    workspace_id: UUID, ontology_id: UUID, sentinel_id: str
) -> tuple[str, bytes]:
    data = await read_sentinel_export(db, workspace_id, ontology_id, sentinel_id)
    name = str(data["sentinel"].get("name") or "sentinel")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"{name}/SKILL.md", _skill_markdown(data))
        archive.writestr(
            f"{name}/references/sentinel-definition.json",
            json.dumps(data["sentinel"], ensure_ascii=False, indent=2, default=str),
        )
        if data.get("document_md"):
            archive.writestr(f"{name}/references/business-document.md", str(data["document_md"]))
    return f"{name}.zip", buffer.getvalue()
