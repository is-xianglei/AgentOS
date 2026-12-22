"""本体工具（docs/ontology-design.html P6）：Agent 查询本体结构与实例、执行动作、维护动态哨兵、写入业务语义层。

只允许绑定到自建 Agent 与 Workflow 节点，不进 lead 的默认工具集。执行动作的工具声明 requires_approval，
接入 AgentOS 已有的工具审批；动作自身的审批闸门（L1）照常生效，人审通过前只写 pending 日志。
站内通知和其他效果一样随写入提交；webhook 记为待发送，由人工在治理页处理（提交后不再做外部 I/O）。
工具直接拿执行器开的会话调用各域 Service；业务错误以 AgentException 抛出，执行器记为失败并把错误文本回给模型。
"""


import json
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.tool import (
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    ToolProfile,
    tool_policy,
)
from ontology import snapshot as snap
from ontology.service import OntologyService
from ontology.workspace import write_semantic
from ontology_runtime.governance import GovernanceService
from ontology_runtime.service import OntologyRuntimeService

_PROFILES: frozenset[ToolProfile] = frozenset({"user_agent", "workflow_node", "delegate"})
_MAX_ROWS = 50


async def _authorize_workspace(ctx: ToolContext, permission: Permission) -> UUID:
    if ctx.workspace_id is None or ctx.user_id is None:
        raise AgentException.message("本体工具需要可信用户与工作区")
    await AuthorizationService(ctx.require_db()).require(ctx.workspace_id, ctx.user_id, permission)
    return ctx.workspace_id


def _resolve(items: list[dict[str, Any]], key: str) -> dict[str, Any] | None:
    return next(
        (
            item
            for item in items
            if str(item.get("id")) == key
            or item.get("name") == key
            or item.get("display_name") == key
        ),
        None,
    )


# ---------------------------------------------------------------------------
class OntologyListInput(BaseModel):
    name: str | None = Field(
        default=None,
        description="本体名称的全部或一部分，用于在当前工作区模糊搜索。结果按创建时间倒序，最多 100 条。",
    )


class OntologyListTool(PydanticTool):
    name = "OntologyList"
    description = "列出当前工作区的本体：ID、名称、领域、状态、当前发布版本与对象类型数等。"
    input_model = OntologyListInput
    policy = tool_policy(
        "OntologyList",
        "leaf",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: OntologyListInput, ctx: ToolContext) -> str:
        workspace_id = await _authorize_workspace(ctx, Permission.ONTOLOGY_READ)
        page = await OntologyService(ctx.require_db()).list_page(
            workspace_id, name=args.name, domain=None, page=1, page_size=100
        )
        items = [
            {
                "id": item.id,
                "name": item.name,
                "domain": item.domain,
                "status": item.status,
                "current_release_id": item.current_release_id,
                "version": item.version,
                "object_types": item.entity_count,
                "link_types": item.relation_count,
                "actions": item.action_count,
            }
            for item in page.items
        ]
        return json.dumps(items, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
def ontology_contract(data: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """主 Agent 和自建 Agent 共用的对象、关系和动作签名。"""
    return {
        "object_types": [
            {
                "id": item.get("id"),
                "name": item.get("name"),
                "display_name": item.get("display_name"),
                "primary_key": item.get("primary_key"),
                "properties": [
                    {
                        "name": prop.get("name"),
                        "type": prop.get("type"),
                        "source": prop.get("source", "stored"),
                    }
                    for prop in item.get("properties") or []
                ],
            }
            for item in data["object_types"]
        ],
        "link_types": [
            {
                "id": item.get("id"),
                "name": item.get("name"),
                "source": item.get("source_object_type_id"),
                "target": item.get("target_object_type_id"),
            }
            for item in data["link_types"]
        ],
        "actions": [
            {
                "id": item.get("id"),
                "name": item.get("name"),
                "display_name": item.get("display_name"),
                "object_type_id": item.get("object_type_id"),
                "parameters": [
                    {
                        "name": param.get("name"),
                        "type": param.get("type"),
                        "required": param.get("required"),
                    }
                    for param in item.get("parameters") or []
                ],
                "requires_approval": item.get("requires_approval"),
            }
            for item in data["actions"]
        ],
    }


class OntologyDescribeInput(BaseModel):
    ontology_id: UUID = Field(description="本体ID")


class OntologyDescribeTool(PydanticTool):
    name = "OntologyDescribe"
    description = (
        "查看本体当前发布（未发布时为最新草稿）的结构：对象类型与属性、关系类型、动作及参数、函数、哨兵。"
        "查询实例和执行动作前先用它弄清类型名与属性名。"
    )
    input_model = OntologyDescribeInput
    policy = tool_policy(
        "OntologyDescribe",
        "leaf",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: OntologyDescribeInput, ctx: ToolContext) -> str:
        workspace_id = await _authorize_workspace(ctx, Permission.ONTOLOGY_READ)
        service = OntologyService(ctx.require_db())
        ontology = await service.get_ontology(workspace_id, args.ontology_id)
        version = await service.effective_version(ontology)
        data = snap.normalize_snapshot(version.snapshot if version else None)
        payload = {
            "ontology": {
                "id": ontology.id,
                "name": ontology.name,
                "version": version.version_number if version else None,
            },
            **ontology_contract(data),
            "functions": [
                {"id": item.get("id"), "name": item.get("name"), "body": item.get("body")}
                for item in data["functions"]
            ],
            "sentinels": [
                {"id": item.get("id"), "name": item.get("name"), "condition": item.get("condition")}
                for item in data["sentinels"]
            ],
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class OntologyQueryInput(BaseModel):
    ontology_id: UUID = Field(description="本体ID")
    object_type: str | None = Field(
        default=None, description="对象类型的 ID 或名称；查单个实例时可省略"
    )
    instance_id: str | None = Field(
        default=None, description="实例ID（instance_key）；给出时返回该实例详情与关联"
    )
    keyword: str | None = Field(default=None, description="在实例 ID 与属性值里模糊匹配")
    filters: dict[str, list[Any]] | None = Field(default=None, description="属性名 → 允许值列表")
    limit: int = Field(default=20, ge=1, le=_MAX_ROWS, description="最多返回条数")


class OntologyQueryTool(PydanticTool):
    name = "OntologyQuery"
    description = "查询本体当前发布的实例：按对象类型分页筛选，或按实例 ID 查看详情与一跳关联。"
    input_model = OntologyQueryInput
    policy = tool_policy(
        "OntologyQuery",
        "leaf",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: OntologyQueryInput, ctx: ToolContext) -> str:
        workspace_id = await _authorize_workspace(ctx, Permission.ONTOLOGY_READ)
        runtime = OntologyRuntimeService(ctx.require_db())
        ontology = await runtime.ontologies.get_ontology(workspace_id, args.ontology_id)
        release = await runtime.ontologies.require_release(ontology)
        if args.instance_id:
            payload = await runtime.instance_detail(ontology, release, args.instance_id)
            if payload is None:
                raise AgentException.message(f"实例 {args.instance_id} 不存在")
            return json.dumps(payload, ensure_ascii=False, default=str)
        data = snap.normalize_snapshot(release.snapshot)
        resolved = _resolve(data["object_types"], args.object_type or "")
        if resolved is None:
            raise AgentException.message(
                "需要有效的 object_type（ID 或名称），可先调用 OntologyDescribe"
            )
        page = await runtime.object_page(
            ontology,
            release,
            str(resolved.get("id")),
            page=1,
            page_size=args.limit,
            keyword=args.keyword,
            filters=args.filters or {},
            source=None,
        )
        payload = {
            "total": page["total"],
            "items": [
                {"id": item["id"], "properties": item["properties"], "computed": item["computed"]}
                for item in page["items"]
            ],
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class OntologyRunActionInput(BaseModel):
    ontology_id: UUID = Field(description="本体ID")
    action: str = Field(description="动作的 ID 或名称")
    target_instance_id: str | None = Field(default=None, description="目标实例ID（instance_key）")
    parameters: dict[str, Any] = Field(default_factory=dict, description="动作参数")
    dry_run: bool = Field(default=False, description="只校验不执行")


class OntologyRunActionTool(PydanticTool):
    name = "OntologyRunAction"
    description = (
        "在本体当前发布上执行动作。动作需要人工审批时只写待审批记录；dry_run 只做参数与规则校验。"
        "返回执行日志：状态、效果、校验错误。"
    )
    input_model = OntologyRunActionInput
    policy = tool_policy(
        "OntologyRunAction",
        "mutation",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        requires_approval=True,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: OntologyRunActionInput, ctx: ToolContext) -> str:
        workspace_id = await _authorize_workspace(ctx, Permission.ONTOLOGY_EXECUTE)
        governance = GovernanceService(ctx.require_db())
        ontology = await governance.ontologies.get_ontology(workspace_id, args.ontology_id)
        release = await governance.ontologies.require_release(ontology)
        action = _resolve(snap.normalize_snapshot(release.snapshot)["actions"], args.action)
        if action is None:
            raise AgentException.message(f"动作 {args.action} 不存在，可先调用 OntologyDescribe")
        outcome = await governance.run_action(
            workspace_id,
            ontology.id,
            str(action.get("id")),
            args.target_instance_id,
            args.parameters,
            args.dry_run,
            ctx.user_id,
            trigger_source="assistant",
            session_id=ctx.session_id,
        )
        log = outcome.log
        payload = {
            "log_id": log["id"],
            "status": log["status"],
            "effects": log["effects"],
            "validation_errors": log["validation_errors"],
            "error_message": log["error_message"],
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class OntologySentinelInput(BaseModel):
    ontology_id: UUID = Field(description="本体ID")
    operation: Literal["list", "save", "trial", "enable", "disable"] = Field(
        description="list 列出动态哨兵；save 新建或修改（需要 definition）；trial 在当前发布上试跑；enable / disable 启停"
    )
    sentinel_id: str | None = Field(
        default=None, description="哨兵ID，trial / enable / disable 时必填"
    )
    definition: dict[str, Any] | None = Field(
        default=None,
        description="哨兵定义：name、display_name、bindings[{alias, object_type_id, filter}]、links、condition、"
        "action_ids、action_parameters、on_change、on_schedule、scan_interval_seconds、trigger_mode",
    )
    muted: bool = Field(default=True, description="启用时是否先以影子模式运行（只记录不执行）")


class OntologySentinelTool(PydanticTool):
    name = "OntologySentinel"
    description = "维护助手动态哨兵：不进版本快照、绑定当前发布。启用前必须在当前发布上试跑通过；建议先以影子模式启用观察命中。"
    input_model = OntologySentinelInput
    policy = tool_policy(
        "OntologySentinel",
        "mutation",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: OntologySentinelInput, ctx: ToolContext) -> str:
        governance = GovernanceService(ctx.require_db())
        permissions = {
            "list": Permission.ONTOLOGY_READ,
            "save": Permission.ONTOLOGY_WRITE,
            "trial": Permission.ONTOLOGY_EXECUTE,
            "enable": Permission.ONTOLOGY_MANAGE,
            "disable": Permission.ONTOLOGY_MANAGE,
        }
        workspace_id = await _authorize_workspace(ctx, permissions[args.operation])
        if args.operation == "list":
            ontology = await governance.ontologies.get_ontology(workspace_id, args.ontology_id)
            return json.dumps(
                await governance.runtime.dynamic_sentinel_views(ontology, None),
                ensure_ascii=False,
                default=str,
            )
        if args.operation == "save":
            if not args.definition:
                raise AgentException.message("save 需要 definition")
            return json.dumps(
                await governance.upsert_dynamic_sentinel(
                    workspace_id, args.ontology_id, args.definition, ctx.user_id, ctx.session_id
                ),
                ensure_ascii=False,
                default=str,
            )
        if not args.sentinel_id:
            raise AgentException.message(f"{args.operation} 需要 sentinel_id")
        if args.operation == "trial":
            return json.dumps(
                await governance.trial_dynamic_sentinel(workspace_id, args.ontology_id, args.sentinel_id),
                ensure_ascii=False,
                default=str,
            )
        return json.dumps(
            await governance.set_dynamic_sentinel_state(
                workspace_id,
                args.ontology_id,
                args.sentinel_id,
                args.operation == "enable",
                args.muted,
            ),
            ensure_ascii=False,
            default=str,
        )


# ---------------------------------------------------------------------------
class OntologySemanticWriteInput(BaseModel):
    ontology_id: UUID = Field(description="本体ID")
    version_id: UUID | None = Field(default=None, description="草稿版本ID；省略时写最新草稿")
    document_title: str = Field(max_length=200, description="业务文档标题")
    document_md: str = Field(max_length=200_000, description="业务文档 Markdown")
    canvas: dict[str, Any] | None = Field(
        default=None,
        description="七类业务模型：objects、actors、behaviors、events、rules、processes、scenarios；省略时保留原画布",
    )


class OntologySemanticWriteTool(PydanticTool):
    name = "OntologySemanticWrite"
    description = (
        "把业务探索得到的业务文档与业务模型画布写进本体草稿的语义层，供建模与一致性检查使用。"
    )
    input_model = OntologySemanticWriteInput
    policy = tool_policy(
        "OntologySemanticWrite",
        "mutation",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: OntologySemanticWriteInput, ctx: ToolContext) -> str:
        workspace_id = await _authorize_workspace(ctx, Permission.ONTOLOGY_WRITE)
        result = await write_semantic(
            ctx.require_db(),
            workspace_id,
            args.ontology_id,
            args.version_id,
            args.document_title,
            args.document_md,
            args.canvas,
            ctx.session_id,
        )
        return json.dumps(result, ensure_ascii=False, default=str)
