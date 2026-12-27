"""ModelResolver 的实现：工作区模型配置优先，没有可用配置时回落 .env 的全局 provider。

会话、子代理、Workflow 与 Memory 任务的模型选择规则都收在这里。工作区配置经读取操作
（model_service.service.select_model_endpoint）读出端点值对象，读完事务即结束，建客户端在事务之外，
解析器因此不绑定任何数据库会话，进程里一个实例即可。
.env 路径不再改客户端属性，思考强度只放进返回的 ModelSettings，由客户端按调用翻译成各家参数。
"""


from dataclasses import replace
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from harness.adapters.models.builder import build_resolved_model
from harness.adapters.models.factory import create_model_client
from harness.app.ports import (
    Effort,
    ModelSettings,
    ModelUsageContext,
    ModelUsageRecorder,
    ResolvedModel,
    SessionModelOptions,
)
from harness.domain.model_usage import ModelCallOwner
from model_service.service import select_model_endpoint


def resolve_env_model(scenario: str, effort: Effort | None) -> ResolvedModel:
    """按 .env 的全局 provider 与场景模型建客户端；模型名取工厂按场景解析出的结果。"""
    client = create_model_client(scenario=scenario)
    return ResolvedModel(
        client=client,
        settings=ModelSettings(model_id=client.model, effort=effort),
        fetch_capacity=client.capacity.fetch,
        count_input=client.count_context_input,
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
        """优先用工作区的模型服务配置；没有可用配置时回落到 .env 的全局 provider。

        工作区端点未指定思考强度时按 fast 处理；.env 端点未指定时沿用 {provider}_thinking_*。
        """
        endpoint = None
        if workspace_id is not None:
            endpoint = await select_model_endpoint(
                db, workspace_id, user_id, provider_id, scenario
            )
        if endpoint is not None:
            model = build_resolved_model(endpoint, effort)
        else:
            model = resolve_env_model(scenario, effort)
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

        旧任务只存了 .env 模型名、没有 provider，不能迁往后来新增的数据库端点；
        冻结的模型名由调用方写进 ModelSettings.model_id，这里只负责选端点。
        """
        if model and not provider_id:
            resolved = resolve_env_model(scenario, None)
            return self._with_usage(resolved, workspace_id, user_id, scenario)
        return await self.resolve(
            db, workspace_id, user_id, scenario, provider_id=provider_id
        )
