"""ModelResolver 的实现：所有模型端点和场景输出上限都来自工作区配置。

会话、子代理、Workflow 与 Memory 任务的模型选择规则都收在这里。工作区配置经读取操作
（model_service.service.select_model_endpoint）读出端点值对象，读完事务即结束，建客户端在事务之外，
解析器因此不绑定任何数据库会话，进程里一个实例即可。
客户端构造在端点值对象读取完成后进行，解析器因此不绑定数据库会话。
"""


from dataclasses import replace
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.adapters.models.builder import build_resolved_model
from harness.app.ports import (
    Effort,
    ModelSettings,
    ModelUsageContext,
    ModelUsageRecorder,
    ResolvedModel,
    SessionModelOptions,
)
from harness.domain.model_usage import ModelCallOwner
from model_service.service import (
    read_workspace_policy,
    select_model_endpoint,
    select_model_endpoint_by_name,
)


class DatabaseModelResolver:
    """按工作区模型配置解析模型，查询复用调用方的异步会话。"""

    def __init__(self, recorder: ModelUsageRecorder) -> None:
        self._recorder = recorder

    def _with_usage(
        self,
        model: ResolvedModel,
        workspace_id: UUID | None,
        user_id: UUID | None,
        scenario: str,
    ) -> ResolvedModel:
        owner = ModelCallOwner(
            workspace_id=workspace_id,
            user_id=user_id,
            model_provider_id=model.provider_record_id,
            source=scenario,
            scenario=scenario,
        )
        usage = ModelUsageContext(owner=owner, recorder=self._recorder)
        return replace(model, settings=replace(model.settings, usage=usage))

    async def resolve(
        self,
        db: AsyncSession,
        workspace_id: UUID | None,
        user_id: UUID | None,
        scenario: str,
        *,
        provider_id: UUID | None = None,
        effort: Effort | None = None,
    ) -> ResolvedModel:
        """只从工作区配置解析端点和场景输出上限。"""
        if workspace_id is None:
            raise AgentException.message("当前模型调用缺少工作区，无法解析工作区模型")
        endpoint = await select_model_endpoint(db, workspace_id, user_id, provider_id, scenario)
        if endpoint is None:
            raise AgentException.message(
                "当前工作区没有可用模型，请联系管理员配置模型",
                {"workspace_id": str(workspace_id), "scenario": scenario},
            )
        max_tokens = await read_workspace_policy(db, workspace_id, scenario)
        model = build_resolved_model(endpoint, effort, max_tokens)
        return self._with_usage(model, workspace_id, user_id, scenario)

    async def for_session(
        self, db: AsyncSession, session: SessionModelOptions, scenario: str
    ) -> ResolvedModel:
        """按会话保存的模型选项解析。

        agent 场景始终使用会话上的供应商；其余场景只有用户显式指定过供应商时才沿用，
        否则交给工作区为该场景配置的角色。
        """
        provider_id = None
        if scenario == "agent":
            provider_id = getattr(session, "model_provider_id", None)
        else:
            session_extra: dict[str, Any] = getattr(session, "extra", None) or {}
            if session_extra.get("model_provider_override"):
                provider_id = getattr(session, "model_provider_id", None)
        return await self.resolve(
            db,
            session.workspace_id,
            session.user_id,
            scenario,
            provider_id=provider_id,
            effort=Effort.parse(getattr(session, "thinking_effort", Effort.FAST)),
        )

    async def for_frozen_job(
        self,
        db: AsyncSession,
        workspace_id: UUID,
        user_id: UUID,
        scenario: str,
        *,
        model: str | None,
        provider_id: UUID | None,
    ) -> ResolvedModel:
        """按后台任务入队时冻结的模型解析。

        冻结模型名与 provider 时按工作区端点精确定位；未冻结时使用当前工作区场景指派。
        """
        if model and not provider_id:
            endpoint = await select_model_endpoint_by_name(db, workspace_id, model)
            max_tokens = await read_workspace_policy(db, workspace_id, scenario)
            resolved = build_resolved_model(endpoint, None, max_tokens)
            return self._with_usage(resolved, workspace_id, user_id, scenario)
        return await self.resolve(
            db, workspace_id, user_id, scenario, provider_id=provider_id
        )
