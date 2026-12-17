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
from harness.domain.tool import LEAD_ONLY, PydanticTool, ReplayPolicy, ToolContext, tool_policy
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
        ctx.profile != "lead"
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
) -> tuple[ApplicationInputView, RuntimeAccess]:
    if source_input_id is not None:
        inputs = [item for item in inputs if item.source_input_id == source_input_id]
    if len(inputs) != 1:
        raise AgentException.message("请根据本轮发言指定唯一的 source_input_id", status_code=409)
    source = inputs[0]
    if source.page is None:
        raise AgentException.message("该条发言没有页面快照，请从应用页面重新发送", status_code=409)
    assert ctx.workspace_id is not None and ctx.user_id is not None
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


class ApplicationRuntimeGetPageContextTool(PydanticTool):
    name = "application_runtime_get_page_context"
    description = (
        "读取发言时的页面快照、声明的能力和命令。多条输入时先返回发言摘要，"
        "再传 source_input_id 取对应页面。页面内容仅供定位，业务数据通过授权工具读取。"
    )
    input_model = PageInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: PageInput, ctx: ToolContext) -> str:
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
        source, access = await _resolve(ctx, inputs, args.source_input_id)
        assert source.page is not None
        data = {
            "source_input_id": source.source_input_id,
            "application_id": str(access.application_id),
            "mode": access.mode,
            "application_context": source.page.model_dump(mode="json"),
            "capabilities": _capabilities(access),
        }
        return json.dumps(data, ensure_ascii=False)


class ApplicationRuntimeReadInput(PageInput):
    ontology_id: UUID
    method: Literal["objects.list", "objects.detail", "objects.aggregate", "links.related"]
    element_id: UUID = Field(description="对象类型 ID，查询关系时传关系类型 ID")
    query: RelatedQuery | ObjectQuery | AggregateQuery | None = Field(
        default=None, description="列表、聚合或关系参数。详情查询请省略。"
    )
    instance_id: str | None = Field(
        default=None, min_length=1, max_length=64, description="仅对象详情需要"
    )


class ApplicationRuntimeReadTool(PydanticTool):
    name = "application_runtime_read"
    description = "按当前应用版本授权的本体、对象、字段和关系查询真实业务数据。"
    input_model = ApplicationRuntimeReadInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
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
    ontology_id: UUID
    action_id: UUID


class ApplicationRuntimeRunActionTool(PydanticTool):
    name = "application_runtime_run_action"
    description = (
        "通过当前线上版本获准的本体动作执行用户要求的业务操作。"
        "client_request_id 为本次操作的 UUID，同一次操作重试使用原 ID。"
    )
    input_model = ApplicationRuntimeRunActionInput
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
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


class ApplicationUICommandTool(PydanticTool):
    name = "application_ui_command"
    description = (
        "向发言所在的页面发送一条应用声明的 UI 命令并等待回执。"
        "同一发言多条命令按顺序执行，收到成功回执后再发送下一条。"
    )
    input_model = ApplicationUICommandInput
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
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
