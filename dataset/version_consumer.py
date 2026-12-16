"""数据集版本发布或审核通过后，按当前发布的映射设置自动灌入本体。"""

import logging
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ValidationError

from core.config import settings
from core.task_queue import ConsumerSpec, RetryTask, delivery_attempt
from database.engine import AsyncSessionLocal
from dataset.service import VERSION_TOPIC
from ontology_runtime import actions, apply

logger = logging.getLogger(__name__)


class VersionEvent(BaseModel):
    event_id: UUID
    dataset_id: UUID
    version_id: UUID
    event_type: Literal["version_published", "review_approved"]


async def handle_version(payload: dict[str, Any]) -> None:
    try:
        event = VersionEvent.model_validate(payload)
    except ValidationError as exc:
        logger.error("数据集版本消息无效，错误数=%s", exc.error_count())
        return
    delay = min(3600, 30 * 2 ** min(delivery_attempt() - 1, 7))
    try:
        async with AsyncSessionLocal() as db:
            targets = await apply.auto_apply_targets(
                db, event.dataset_id, event.version_id, event.event_type
            )
    except Exception as exc:
        logger.exception("读取自动灌入目标失败，事件 ID=%s", event.event_id)
        raise RetryTask(delay) from exc

    # 每个映射独立提交。某个映射失败不影响其他映射，重投时跳过已成功的版本。
    failure: Exception | None = None
    for target in targets:
        try:
            async with AsyncSessionLocal() as db:
                await actions.apply_mapping(
                    db,
                    target.workspace_id,
                    target.ontology_id,
                    target.mapping_id,
                    None,
                    expected=target,
                )
                await db.commit()
        except Exception as exc:
            failure = exc
            logger.exception(
                "数据集自动灌入失败，事件 ID=%s，本体 ID=%s，映射 ID=%s",
                event.event_id,
                target.ontology_id,
                target.mapping_id,
            )
    if failure is not None:
        raise RetryTask(delay) from failure


def version_consumers() -> list[ConsumerSpec]:
    if not settings.ontology_workers_enabled:
        return []
    consumer = ConsumerSpec(
        name=VERSION_TOPIC,
        durable="agentos-dataset-version",
        handler=handle_version,
        max_deliver=-1,
    )
    return [consumer]
