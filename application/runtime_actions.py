"""运行时动作的事务提交、外部效果派发和最终状态读取。"""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from application.runtime_service import ApplicationRuntimeService, RuntimeAccess
from ontology.actions import invalidate
from ontology_runtime.actions import deliver_external


async def run_action(
    db: AsyncSession,
    access: RuntimeAccess,
    ontology_id: UUID,
    action_id: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    runtime = ApplicationRuntimeService(db)
    outcome = await runtime.run_action(access, ontology_id, action_id, payload)
    await db.commit()
    if outcome.external:
        await deliver_external(db, outcome.external)
        await db.commit()
    await invalidate()
    return await runtime.action_status(access, ontology_id, action_id, outcome.log["id"])
