"""主 Agent 的应用运行工具。所有页面身份都取自本轮已认领的用户发言。"""

from __future__ import annotations

import json
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from application.runtime_context import APPLICATION_RUNTIME_KIND
from application.runtime_service import ActionInput, ApplicationRuntimeService, RuntimeAccess
from core.errors import AgentException
from harness.domain.tool import (
    CONTEXT_LEADS,
    LEAD_ONLY,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)
from ontology.snapshot import find_element
from ontology_runtime.queries import AggregateQuery, ObjectQuery, RelatedQuery
from session.contexts import register_context_tools
from session.models import CLIENT_INPUT_ID_MAX_LENGTH
from session.service import ApplicationInputView, SessionService


class PageInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_input_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=CLIENT_INPUT_ID_MAX_LENGTH,
        description="本轮发言 ID。多条输入时须显式指定，使用页面上下文工具返回的 ID。",
    )


async def _inputs(ctx: ToolContext) -> list[ApplicationInputView]:
    if (
        not ctx.is_context_lead
        or ctx.turn_id is None
        or ctx.workspace_id is None
        or ctx.user_id is None
    ):
        raise AgentException.message("应用运行工具仅供工作区主 Agent 调用", status_code=403)
    return await SessionService(ctx.require_db()).application_inputs(
        ctx.session_id, ctx.turn_id, ctx.user_id, ctx.workspace_id
    )


async def _resolve(
    ctx: ToolContext,
    inputs: list[ApplicationInputView],
    source_input_id: str | None,
    *,
    action_db: AsyncSession | None = None,
    allow_bindings_without_page: bool = False,
) -> tuple[ApplicationInputView, RuntimeAccess]:
    # _inputs 已校验轮次与活跃会话的绑定，只能在本轮已认领的发言中选择来源。
    if source_input_id is not None:
        inputs = [item for item in inputs if item.source_input_id == source_input_id]
    if len(inputs) != 1:
        raise AgentException.message("请根据本轮发言指定唯一的 source_input_id", status_code=409)
    source = inputs[0]
    assert ctx.workspace_id is not None and ctx.user_id is not None
    if source.page is None:
        # 正式会话固定到发布版。无页面时只读该版本的绑定，不能替预览选择构建。
        if (
            not allow_bindings_without_page
            or action_db is not None
            or source.production_version_id is None
        ):
            raise AgentException.message(
                "该条发言没有页面快照，请从应用页面重新发送", status_code=409
            )
        access = await ApplicationRuntimeService(ctx.require_db()).resolve(
            ctx.workspace_id, ctx.user_id, ctx.session_id
        )
        if (
            access.mode != "production"
            or access.application_version_id != source.production_version_id
        ):
            raise AgentException.message("应用运行会话目标已变化", status_code=409)
        return source, access
    service = ApplicationRuntimeService(action_db or ctx.require_db())
    access = await service.validate_application_context(
        ctx.workspace_id,
        ctx.user_id,
        ctx.session_id,
        source.page,
        for_write=action_db is not None,
    )
    return source, access


def _capabilities(access: RuntimeAccess) -> dict[str, Any]:
    """只给已授权的元素补上显示名和动作入参，保留应用声明的字段范围。"""
    data = access.capabilities.model_dump(mode="json")
    elements = (
        ("objects", "object_types", "object_type_id"),
        ("links", "link_types", "link_type_id"),
        ("actions", "actions", "action_id"),
    )
    for scope in data["ontologies"]:
        contract = access.contracts.get(UUID(scope["ontology_id"]))
        if contract is None:
            continue
        for kind, section, identifier in elements:
            for item in scope[kind]:
                detail = find_element(contract.snapshot, section, item[identifier])
                if detail is None:
                    continue
                item["name"] = detail.get("display_name") or detail.get("name")
                if kind == "actions":
                    item["parameters"] = [
                        {key: param.get(key) for key in ("name", "type", "required")}
                        for param in detail.get("parameters") or []
                    ]
    return data


class ApplicationRuntimeGetPageContextTool(PydanticTool[PageInput]):
    name = "application_runtime_get_page_context"
    description = (
        "读取正式发布版或预览构建关联的本体、发言时的页面快照及可用字段、动作参数和页面命令。"
        "预览与当前草稿可能不同，查询草稿绑定时以草稿描述为准。"
        "本体清单看 ontology_bindings，ontology_bindings_complete 为 false 表示清单不完整。"
        "正式应用无快照时仅返回绑定信息，has_page 为 false。"
        "多条输入时先返回发言摘要，再传 source_input_id 取对应页面。"
        "页面只用于定位，按 capabilities 选择工具和 ID，数据用 application_runtime_read 核实。"
    )
    input_model = PageInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: PageInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        inputs = await _inputs(ctx)
        if args.source_input_id is None and len(inputs) > 1:
            summaries = [
                {
                    "source_input_id": item.source_input_id,
                    "content": item.content[:300],
                    "has_page": item.page is not None,
                }
                for item in inputs
            ]
            return json.dumps({"inputs": summaries}, ensure_ascii=False)
        source, access = await _resolve(
            ctx, inputs, args.source_input_id, allow_bindings_without_page=True
        )
        # 已绑定但未声明对象的本体也在清单内。名称只按本轮获准的固定契约查询。
        release_ids: list[UUID] = []
        for binding in access.ontologies:
            contract = access.contracts.get(binding.ontology_id)
            if (
                contract is not None
                and contract.ontology_id == binding.ontology_id
                and contract.release_id == binding.ontology_release_id
            ):
                release_ids.append(binding.ontology_release_id)
        bindings = await ApplicationService(ctx.require_db()).ontology_bindings(
            access.workspace_id, release_ids
        )
        data: dict[str, Any] = {
            "source_input_id": source.source_input_id,
            "application_id": str(access.application_id),
            "application_version_id": str(access.application_version_id),
            "mode": access.mode,
            "has_page": source.page is not None,
            "ontology_bindings": [item.model_dump(mode="json") for item in bindings],
            "ontology_bindings_complete": len(bindings) == len(access.ontologies),
        }
        if source.page is not None:
            data["application_context"] = source.page.model_dump(mode="json")
            data["capabilities"] = _capabilities(access)
        return json.dumps(data, ensure_ascii=False)


class ApplicationRuntimeReadInput(PageInput):
    ontology_id: UUID = Field(description="当前页面 capabilities 中的本体 ID")
    method: Literal["objects.list", "objects.detail", "objects.aggregate", "links.related"]
    element_id: UUID = Field(description="对象类型 ID，查询关系时传关系类型 ID")
    query: RelatedQuery | ObjectQuery | AggregateQuery | None = Field(
        default=None,
        description=(
            "列表及关系用 page、page_size 分页，filters 各值为数组。"
            "关系还需在 query 内传 instance_id 和 direction。聚合传 metrics 及可选 filters。"
            "详情省略 query，在顶层传 instance_id。"
        ),
    )
    instance_id: str | None = Field(
        default=None, min_length=1, max_length=64, description="仅对象详情需要"
    )


class ApplicationRuntimeReadTool(PydanticTool[ApplicationRuntimeReadInput]):
    name = "application_runtime_read"
    description = (
        "按当前应用授权查询实例或关系。items 仅含本页，total 为匹配实例总数，"
        "links.related 对关联实例去重。按对象类型统计用 objects.aggregate，保持相同筛选条件，"
        "按 metrics 中的指标、字段和值回答。count 省略字段统计实例数，指定字段统计非空值数。"
        "数值聚合忽略非数值，空结果不能当作零。"
    )
    input_model = ApplicationRuntimeReadInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationRuntimeReadInput, ctx: ToolContext) -> str:
        _, access = await _resolve(ctx, await _inputs(ctx), args.source_input_id)
        query = args.query.model_dump(mode="json", exclude_none=True) if args.query else {}
        result = await ApplicationRuntimeService(ctx.require_db()).read(
            access, args.ontology_id, args.method, str(args.element_id), query, args.instance_id
        )
        return json.dumps(result, ensure_ascii=False, default=str)


class ApplicationRuntimeRunActionInput(PageInput, ActionInput):
    ontology_id: UUID = Field(description="当前页面 capabilities 中的本体 ID")
    action_id: UUID = Field(description="该本体在当前应用获准的动作 ID")


class ApplicationRuntimeRunActionTool(PydanticTool[ApplicationRuntimeRunActionInput]):
    name = "application_runtime_run_action"
    description = (
        "仅在用户明确要求执行时提交当前正式应用获准的业务动作，无 dry_run。"
        "按发言快照核对目标实例和动作参数，client_request_id 为本次操作的 UUID。"
        "同一操作重试沿用原 ID、目标和参数。以返回的 log_id 和 status 为准，"
        "pending、executing 尚未完成，failed、rejected 未成功。成功后另核对页面刷新回执。"
    )
    input_model = ApplicationRuntimeRunActionInput
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        requires_approval=True,
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: ApplicationRuntimeRunActionInput, ctx: ToolContext) -> str:
        from application.runtime_actions import run_action

        inputs = await _inputs(ctx)
        payload = args.model_dump(mode="json", include=set(ActionInput.model_fields))
        # 运行态动作提交后才能派发外部效果，独立事务避免提前提交主 Agent 轮次。
        async with AsyncSession(
            bind=ctx.require_db().bind,
            expire_on_commit=False,
            autoflush=False,
            join_transaction_mode="create_savepoint",
        ) as action_db:
            _, access = await _resolve(ctx, inputs, args.source_input_id, action_db=action_db)
            result = await run_action(
                action_db, access, args.ontology_id, str(args.action_id), payload
            )
        return json.dumps(result, ensure_ascii=False, default=str)


class ApplicationUICommandInput(PageInput):
    command: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)


class ApplicationUICommandTool(PydanticTool[ApplicationUICommandInput]):
    name = "application_ui_command"
    description = (
        "按声明的命令名和输入结构向发言所在的页面发送一条 UI 命令。"
        "仅 handled=true 表示页面已处理，可继续下一条。超时时结果未知。"
        "页面回执不能证明业务动作成功。"
    )
    input_model = ApplicationUICommandInput
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: ApplicationUICommandInput, ctx: ToolContext) -> str:
        from application.commands import send_ui_command

        if ctx.bus is None:
            raise AgentException.message("页面命令缺少当前轮次事件流")
        source, access = await _resolve(ctx, await _inputs(ctx), args.source_input_id)
        result = await send_ui_command(ctx.bus, access, source, args.command, args.payload)
        return result.model_dump_json()


APPLICATION_PREVIEW_CONTEXT_TOOLS = (
    ApplicationRuntimeGetPageContextTool(),
    ApplicationRuntimeReadTool(),
    ApplicationUICommandTool(),
)
APPLICATION_RUNTIME_CONTEXT_TOOLS = (
    *APPLICATION_PREVIEW_CONTEXT_TOOLS,
    ApplicationRuntimeRunActionTool(),
)
register_context_tools(APPLICATION_RUNTIME_KIND, APPLICATION_RUNTIME_CONTEXT_TOOLS)
