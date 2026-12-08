"""本体工具（docs/ontology-design.html P6）：Agent 查询本体结构与实例、执行动作、维护动态哨兵、写入业务语义层。

只允许绑定到自建 Agent 与 Workflow 节点，不进 lead 的默认工具集。执行动作的工具声明 requires_approval，
接入 AgentOS 已有的工具审批；动作自身的审批闸门（L1）照常生效，人审通过前只写 pending 日志。
站内通知和其他效果一样随写入提交；webhook 记为待发送，由人工在治理页处理（提交后不再做外部 I/O）。
读写各经 ``ctx.read`` / ``ctx.write`` 走一次短事务；业务错误按工具错误文本返回，回合继续。
"""

import json
from typing import Any, Literal

from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from core.errors import AgentException
from harness.domain.tool import (
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    ToolOutput,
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


def _dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def _workspace(ctx: ToolContext) -> int:
    if ctx.workspace_id is None:
        raise AgentException.message("本体工具需要在工作区内的会话里使用")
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


class _OntologyTool(PydanticTool):
    """本体工具：业务错误按工具错误文本返回，回合继续；数据库时限等基础设施错误照常抛出。"""

    async def execute(self, arguments: dict[str, Any], ctx: ToolContext) -> ToolOutput:
        try:
            return await super().execute(arguments, ctx)
        except AgentException as exc:
            code = f"[{exc.code}] " if exc.code else ""
            return ToolOutput.error(f"{code}{exc.message}")


# ---------------------------------------------------------------------------
class OntologyListInput(BaseModel):
    name: str | None = Field(default=None, description="按名称模糊过滤")


def list_ontologies(db: Session, workspace_id: int, name: str | None) -> list[dict[str, Any]]:
    page = OntologyService(db).list_page(workspace_id, name=name, domain=None, page=1, page_size=100)
    return [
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


class OntologyListTool(_OntologyTool):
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
        items = await ctx.require_read()(list_ontologies, _workspace(ctx), args.name)
        return _dump(items)


# ---------------------------------------------------------------------------
class OntologyDescribeInput(BaseModel):
    ontology_id: int = Field(description="本体ID")


def describe_ontology(db: Session, workspace_id: int, ontology_id: int) -> dict[str, Any]:
    service = OntologyService(db)
    ontology = service.get_ontology(workspace_id, ontology_id)
    version = service.effective_version(ontology)
    data = snap.normalize_snapshot(version.snapshot if version else None)
    return {
        "ontology": {
            "id": ontology.id,
            "name": ontology.name,
            "version": version.version_number if version else None,
        },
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
        "functions": [
            {"id": item.get("id"), "name": item.get("name"), "body": item.get("body")}
            for item in data["functions"]
        ],
        "sentinels": [
            {"id": item.get("id"), "name": item.get("name"), "condition": item.get("condition")}
            for item in data["sentinels"]
        ],
    }


class OntologyDescribeTool(_OntologyTool):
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
        return _dump(await ctx.require_read()(describe_ontology, _workspace(ctx), args.ontology_id))


# ---------------------------------------------------------------------------
class OntologyQueryInput(BaseModel):
    ontology_id: int = Field(description="本体ID")
    object_type: str | None = Field(
        default=None, description="对象类型的 ID 或名称；查单个实例时可省略"
    )
    instance_id: str | None = Field(
        default=None, description="实例ID（instance_key）；给出时返回该实例详情与关联"
    )
    keyword: str | None = Field(default=None, description="在实例 ID 与属性值里模糊匹配")
    filters: dict[str, list[Any]] | None = Field(default=None, description="属性名 → 允许值列表")
    limit: int = Field(default=20, ge=1, le=_MAX_ROWS, description="最多返回条数")


def query_ontology(
    db: Session,
    workspace_id: int,
    ontology_id: int,
    object_type: str | None,
    instance_id: str | None,
    keyword: str | None,
    filters: dict[str, list[Any]],
    limit: int,
) -> dict[str, Any]:
    runtime = OntologyRuntimeService(db)
    ontology = runtime.ontologies.get_ontology(workspace_id, ontology_id)
    release = runtime.ontologies.require_release(ontology)
    data = snap.normalize_snapshot(release.snapshot)
    if instance_id:
        record = runtime.repo.instance(ontology.id, instance_id)
        if record is None:
            raise AgentException.message(f"实例 {instance_id} 不存在")
        links = runtime.repo.links_touching([record.id])
        others = runtime.repo.instances_by_ids(
            [
                link.target_instance_id
                if link.source_instance_id == record.id
                else link.source_instance_id
                for link in links
            ]
        )
        return {
            "id": record.instance_key,
            "object_type_id": str(record.object_type_id),
            "properties": dict(record.properties or {}),
            "computed": dict(record.computed or {}),
            "links": [
                {
                    "link_type_id": str(link.link_type_id),
                    "direction": "out" if link.source_instance_id == record.id else "in",
                    "other": others[
                        link.target_instance_id
                        if link.source_instance_id == record.id
                        else link.source_instance_id
                    ].instance_key,
                }
                for link in links[:_MAX_ROWS]
            ],
        }
    resolved = _resolve(data["object_types"], object_type or "")
    if resolved is None:
        raise AgentException.message("需要有效的 object_type（ID 或名称），可先调用 OntologyDescribe")
    page = runtime.object_page(
        ontology,
        release,
        str(resolved.get("id")),
        page=1,
        page_size=limit,
        keyword=keyword,
        filters=filters,
        source=None,
    )
    rows = [
        {"id": item["id"], "properties": item["properties"], "computed": item["computed"]}
        for item in page["items"]
    ]
    return {"total": page["total"], "items": rows}


class OntologyQueryTool(_OntologyTool):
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
        result = await ctx.require_read()(
            query_ontology,
            _workspace(ctx),
            args.ontology_id,
            args.object_type,
            args.instance_id,
            args.keyword,
            args.filters or {},
            args.limit,
        )
        return _dump(result)


# ---------------------------------------------------------------------------
class OntologyRunActionInput(BaseModel):
    ontology_id: int = Field(description="本体ID")
    action: str = Field(description="动作的 ID 或名称")
    target_instance_id: str | None = Field(default=None, description="目标实例ID（instance_key）")
    parameters: dict[str, Any] = Field(default_factory=dict, description="动作参数")
    dry_run: bool = Field(default=False, description="只校验不执行")


def run_ontology_action(
    db: Session,
    workspace_id: int,
    ontology_id: int,
    action_key: str,
    target_instance_id: str | None,
    parameters: dict[str, Any],
    dry_run: bool,
    user_id: int | None,
    session_id: int,
) -> dict[str, Any]:
    governance = GovernanceService(db)
    ontology = governance.ontologies.get_ontology(workspace_id, ontology_id)
    release = governance.ontologies.require_release(ontology)
    action = _resolve(snap.normalize_snapshot(release.snapshot)["actions"], action_key)
    if action is None:
        raise AgentException.message(f"动作 {action_key} 不存在，可先调用 OntologyDescribe")
    outcome = governance.run_action(
        workspace_id,
        ontology.id,
        str(action.get("id")),
        target_instance_id,
        parameters,
        dry_run,
        user_id,
        trigger_source="assistant",
        session_id=session_id,
    )
    log = outcome.log
    return {
        "log_id": log["id"],
        "status": log["status"],
        "effects": log["effects"],
        "validation_errors": log["validation_errors"],
        "error_message": log["error_message"],
    }


class OntologyRunActionTool(_OntologyTool):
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
        result = await ctx.require_write()(
            run_ontology_action,
            _workspace(ctx),
            args.ontology_id,
            args.action,
            args.target_instance_id,
            args.parameters,
            args.dry_run,
            ctx.user_id,
            ctx.session_id,
        )
        return _dump(result)


# ---------------------------------------------------------------------------
class OntologySentinelInput(BaseModel):
    ontology_id: int = Field(description="本体ID")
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


def manage_sentinel(
    db: Session,
    workspace_id: int,
    ontology_id: int,
    operation: str,
    sentinel_id: str | None,
    definition: dict[str, Any] | None,
    muted: bool,
    user_id: int | None,
    session_id: int,
) -> Any:
    governance = GovernanceService(db)
    if operation == "list":
        ontology = governance.ontologies.get_ontology(workspace_id, ontology_id)
        return governance.runtime.dynamic_sentinel_views(ontology, None)
    if operation == "save":
        if not definition:
            raise AgentException.message("save 需要 definition")
        return governance.upsert_dynamic_sentinel(
            workspace_id, ontology_id, definition, user_id, session_id
        )
    if not sentinel_id:
        raise AgentException.message(f"{operation} 需要 sentinel_id")
    if operation == "trial":
        return governance.trial_dynamic_sentinel(workspace_id, ontology_id, sentinel_id)
    return governance.set_dynamic_sentinel_state(
        workspace_id,
        ontology_id,
        sentinel_id,
        operation == "enable",
        muted,
    )


class OntologySentinelTool(_OntologyTool):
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
        view = await ctx.require_write()(
            manage_sentinel,
            _workspace(ctx),
            args.ontology_id,
            args.operation,
            args.sentinel_id,
            args.definition,
            args.muted,
            ctx.user_id,
            ctx.session_id,
        )
        return _dump(view)


# ---------------------------------------------------------------------------
class OntologySemanticWriteInput(BaseModel):
    ontology_id: int = Field(description="本体ID")
    version_id: int | None = Field(default=None, description="草稿版本ID；省略时写最新草稿")
    document_title: str = Field(max_length=200, description="业务文档标题")
    document_md: str = Field(max_length=200_000, description="业务文档 Markdown")
    canvas: dict[str, Any] | None = Field(
        default=None,
        description="七类业务模型：objects、actors、behaviors、events、rules、processes、scenarios；省略时保留原画布",
    )


def write_ontology_semantic(
    db: Session,
    workspace_id: int,
    ontology_id: int,
    version_id: int | None,
    document_title: str,
    document_md: str,
    canvas: dict[str, Any] | None,
    session_id: int,
) -> Any:
    return write_semantic(
        db,
        workspace_id,
        ontology_id,
        version_id,
        document_title,
        document_md,
        canvas,
        session_id,
    )


class OntologySemanticWriteTool(_OntologyTool):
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
        result = await ctx.require_write()(
            write_ontology_semantic,
            _workspace(ctx),
            args.ontology_id,
            args.version_id,
            args.document_title,
            args.document_md,
            args.canvas,
            ctx.session_id,
        )
        return _dump(result)
