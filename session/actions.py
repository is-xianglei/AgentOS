"""会话压缩动作，模型调用在读取和写入快照的事务之外完成。"""

import asyncio
import logging
from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import safe_exception_info
from harness.app.compaction import ContextCompaction
from harness.app.ports import ModelResolver
from harness.domain.context import Context
from harness.domain.roles.compactor import Compactor
from runtime.artifact_context import load_model_artifacts
from runtime.lead_context import ContextWindowEstimator
from session.schemas import ContextWindowResponse, SessionCompactResponse
from session.service import SessionService

logger = logging.getLogger(__name__)
_CONTEXT_PREVIEW_TIMEOUT = 3.0


async def compact_session(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    models: ModelResolver,
    estimate_context: ContextWindowEstimator,
) -> SessionCompactResponse:
    """主动生成历史摘要，压缩有效时才替换模型使用的历史。"""
    service = SessionService(db)
    source = await service.prepare_manual_compaction(session_id, user_id, workspace_id)
    compactor = Compactor()
    history = compactor.micro_compact(source.history)

    def unchanged() -> SessionCompactResponse:
        tokens_before = compactor.estimate_tokens(history)
        return SessionCompactResponse(
            compacted=False,
            history_tokens_before=tokens_before,
            history_tokens_after=tokens_before,
        )

    if source.through_message_id is None or not source.history:
        return unchanged()

    compaction = ContextCompaction()
    model = await models.resolve(db, workspace_id, user_id, "compact")
    compact_settings = model.settings.for_usage("manual_compact", session_id=session_id)
    compaction.model = replace(model, settings=compact_settings)
    await db.commit()

    async def prepare_context(context: Context[None]) -> Context[None]:
        messages = await load_model_artifacts(
            context.messages,
            workspace_id=workspace_id,
            user_id=user_id,
        )
        return replace(context, messages=messages)

    candidate = await compaction.summarize(history, prepare_context=prepare_context)
    if candidate is None:
        return unchanged()
    compacted = candidate.rows()
    result = await service.finish_manual_compaction(
        session_id,
        user_id,
        workspace_id,
        base_snapshot_id=source.snapshot_id,
        through_message_id=source.through_message_id,
        messages=compacted,
        summary=candidate.message.text,
    )
    # 前端收到成功响应就可能发送下一条消息，先提交让新轮次读到快照。
    await db.commit()
    updated_at = datetime.now(UTC)
    preview = None
    try:
        async with asyncio.timeout(_CONTEXT_PREVIEW_TIMEOUT):
            window = await estimate_context(db, result.session, compacted)
        if window is not None:
            preview = ContextWindowResponse.model_validate(window.to_dict(updated_at))
            if not await service.save_compaction_preview(result, preview):
                preview = None
            await db.commit()
    except Exception as exc:
        # 预览所读的配置、远程工具或计数可能不可用，压缩快照已独立提交。
        preview = None
        await db.rollback()
        logger.warning(
            "压缩已完成，上下文估算暂不可用",
            exc_info=safe_exception_info(exc),
            extra={"session_id": session_id, "error_type": type(exc).__name__},
        )
    return SessionCompactResponse(
        compacted=True,
        history_tokens_before=candidate.tokens_before,
        history_tokens_after=candidate.tokens_after,
        context_window=preview,
    )
