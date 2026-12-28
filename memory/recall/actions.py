"""记忆召回的动作层：选择器模型调用与召回编排。

MemoryRecallRunner 先用短会话查已冻结结果和选择器输入，再在数据库事务外调用选择器。
选择失败时另开短会话做词法降级，最后在独立事务里冻结召回结果。
"""

import json
import logging
import time
from dataclasses import replace
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from database.engine import AsyncSessionLocal
from harness.app.model_timeout import model_timeout
from harness.app.ports import ModelClient, ModelResolver, ResolvedModel, error_type_name
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from harness.domain.prompts.memory_jobs import SELECTOR_PROMPT
from memory import policy
from memory.recall.service import (
    FrozenMemory,
    MemorySelection,
    deduplicate_ids,
    freeze_recall,
    read_fallback_selection,
    read_frozen_memory,
    read_recall_input,
)
from memory.repository import MemoryCatalogEntry
from memory.schemas import MemoryReference
from memory.service import read_memory_policy

logger = logging.getLogger(__name__)


class _MemorySelection(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    selected_memory_ids: list[MemoryReference] = Field(max_length=policy.RECALL_MAX_ITEMS)


class MemoryRecallRunner:
    """主 Agent 召回使用独立短会话，继承召回结果时复用调用方的会话。"""

    def __init__(
        self,
        models: ModelResolver,
        llm: ModelClient | None = None,
    ) -> None:
        """models 解析选择器端点（memory_selector 场景）；llm 是测试替身的覆盖项，注入后不经 models。"""
        self.models = models
        self.llm = llm

    async def get_or_create_context(
        self,
        workspace_id: UUID,
        user_id: UUID,
        turn_id: UUID,
        *,
        session_id: UUID,
    ) -> FrozenMemory | None:
        """读取或冻结当前 Turn 的精确 Memory 上下文；同一 Turn 首次冻结后重复调用返回同一份（续跑幂等）。

        冻结时锁定轮次并复用已冻结结果，提交之后子代理可在自己的会话里继承。
        """
        async with AsyncSessionLocal() as db:
            options = await read_memory_policy(db, workspace_id)
            if options is None or not options.recall_enabled:
                return None
            existing = await read_frozen_memory(db, workspace_id, user_id, turn_id, session_id)
            if existing is not None:
                return existing

            started_at = time.perf_counter()
            logger.info(
                "记忆召回开始",
                extra={"session_id": session_id, "turn_id": str(turn_id)},
            )
            recall_input = await read_recall_input(db, workspace_id, user_id, turn_id, session_id)
        selection = await self._select_memory_ids(
            workspace_id,
            user_id,
            recall_input.catalog.snapshot.entries,
            recall_input.recent_texts,
            session_id=session_id,
            turn_id=turn_id,
        )
        async with AsyncSessionLocal() as db:
            # 选择器在事务外执行，期间管理员可能已关闭召回。
            options = await read_memory_policy(db, workspace_id, lock=True)
            if options is None or not options.recall_enabled:
                return None
            frozen = await freeze_recall(
                db,
                workspace_id,
                user_id,
                turn_id,
                session_id,
                recall_input,
                selection,
            )
            await db.commit()
        logger.info(
            "记忆召回完成",
            extra={
                "session_id": session_id,
                "turn_id": str(turn_id),
                "selected_count": frozen.selected_count,
                "selector_status": frozen.selector_status,
                "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
            },
        )
        return frozen.memory

    async def get_frozen_context(
        self,
        db: AsyncSession,
        workspace_id: UUID,
        user_id: UUID,
        turn_id: UUID,
        *,
        session_id: UUID,
    ) -> FrozenMemory | None:
        """只读取 Turn 已冻结的 Memory 上下文，不触发召回；轮次须属于给定租户和会话。"""
        options = await read_memory_policy(db, workspace_id)
        if options is None or not options.recall_enabled:
            return None
        return await read_frozen_memory(db, workspace_id, user_id, turn_id, session_id)

    async def _select_memory_ids(
        self,
        workspace_id: UUID,
        user_id: UUID,
        entries: tuple[MemoryCatalogEntry, ...],
        recent_texts: tuple[str, ...],
        *,
        session_id: UUID,
        turn_id: UUID,
    ) -> MemorySelection:
        """先让选择器模型挑选；超时、出错或返回目录外 ID 时改用词法降级并记录原因。"""
        if not entries or not recent_texts:
            return MemorySelection(())

        # 只记候选集规模，不落任何记忆正文。
        logger.debug(
            "Memory选择器候选集已就绪",
            extra={
                "user_id": user_id,
                "candidate_count": len(entries),
                "recent_text_count": len(recent_texts),
            },
        )
        catalog_ids = {entry.id for entry in entries}
        payload = {
            "recent_user_messages": list(recent_texts),
            "memory_catalog": [
                {
                    "id": str(entry.id),
                    "name": entry.name,
                    "description": entry.description,
                }
                for entry in entries
            ],
        }
        prompt = json.dumps(payload, ensure_ascii=False)
        degraded_reason: str
        try:
            # 超时预算同时覆盖客户端解析和模型调用。
            async with model_timeout(policy.SELECTOR_TIMEOUT_SECONDS) as bind:
                if self.llm is not None:
                    resolved = ResolvedModel.from_client(self.llm)
                else:
                    async with AsyncSessionLocal() as db:
                        resolved = await self.models.resolve(
                            db, workspace_id, user_id, "memory_selector"
                        )
                # 模型名和输出上限均取工作区策略，超时按记忆选择器的运行时预算传入。
                options = replace(
                    resolved.settings.for_usage(
                        "memory_selector", session_id=session_id, turn_id=turn_id
                    ),
                    timeout=policy.SELECTOR_TIMEOUT_SECONDS,
                )
                output = await resolved.client.complete_structured(
                    Context(
                        instruction=SELECTOR_PROMPT.format(max_items=policy.RECALL_MAX_ITEMS),
                        messages=(UserMessage(text=prompt),),
                        output_type=_MemorySelection,
                    ),
                    bind(options),
                )
            memory_ids = deduplicate_ids(output.selected_memory_ids)
            # 只要有一个 ID 不在目录里，整份输出都不可信，改走词法降级。
            if any(memory_id not in catalog_ids for memory_id in memory_ids):
                degraded_reason = "selector_out_of_catalog"
            else:
                return MemorySelection(tuple(memory_ids[: policy.RECALL_MAX_ITEMS]))
        except TimeoutError:
            degraded_reason = "selector_timeout"
            logger.warning("Memory选择器超时，切换词法降级")
        except Exception as exc:
            # 中立 LLM 异常取原始 SDK 类名,与已落库的 degraded_reason 取值口径一致。
            degraded_reason = f"selector_error:{error_type_name(exc)}"[:200]
            logger.exception("Memory选择器失败，切换词法降级")

        async with AsyncSessionLocal() as db:
            fallback_ids = await read_fallback_selection(
                db, workspace_id, user_id, entries, recent_texts
            )
        return MemorySelection(tuple(fallback_ids), degraded_reason)
