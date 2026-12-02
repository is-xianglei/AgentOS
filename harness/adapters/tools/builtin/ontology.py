"""本体工具（docs/ontology-design.html P6）：Agent 查询本体结构与实例、执行动作、维护动态哨兵、写入业务语义层。

都是事务型工具（docs/short-transaction-design.md §7.3），本模块属数据层（R1～R8）。只允许绑定到自建 Agent 与
Workflow 节点，不进 lead 的默认工具集。执行动作的工具声明 requires_approval，接入 AgentOS 已有的工具审批；
动作自身的审批闸门（L1）照常生效，人审通过前只写 pending 日志。站内通知和其他效果一样在事务里写入；
webhook 在工具调用里记为待发送，由人工在治理页处理（事务型工具不能在提交后做外部 I/O）。
"""

import json
from typing import Any, Literal

from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from core.errors import AgentException
from harness.app.uow_port import Outcome
from harness.domain.tool import (
    ReplayPolicy,
    ToolContext,
    ToolOutput,
    ToolProfile,
    TransactionalTool,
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


def _guard(apply: Any) -> Any:
    """业务错误按工具错误文本返回，回合继续；数据库时限等基础设施错误照常抛出。"""

    def wrapped(self: Any, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        try:
            return apply(self, db, args, ctx)
        except AgentException as exc:
            code = f"[{exc.code}] " if exc.code else ""
            return Outcome(ToolOutput.error(f"{code}{exc.message}"))

    return wrapped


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
    name: str | None = Field(default=None, description="按名称模糊过滤")


class OntologyListTool(TransactionalTool):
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

    @_guard
    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = OntologyListInput.model_validate(args)
        page = OntologyService(db).list_page(
            _workspace(ctx), name=parsed.name, domain=None, page=1, page_size=100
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
        return Outcome(ToolOutput.ok(_dump(items)))


# ---------------------------------------------------------------------------
class OntologyDescribeInput(BaseModel):
    ontology_id: int = Field(description="本体ID")


class OntologyDescribeTool(TransactionalTool):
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

    @_guard
    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = OntologyDescribeInput.model_validate(args)
        service = OntologyService(db)
        ontology = service.get_ontology(_workspace(ctx), parsed.ontology_id)
        version = service.effective_version(ontology)
        data = snap.normalize_snapshot(version.snapshot if version else None)
        summary = {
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
        return Outcome(ToolOutput.ok(_dump(summary)))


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


class OntologyQueryTool(TransactionalTool):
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

    @_guard
    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = OntologyQueryInput.model_validate(args)
        runtime = OntologyRuntimeService(db)
        ontology = runtime.ontologies.get_ontology(_workspace(ctx), parsed.ontology_id)
        release = runtime.ontologies.require_release(ontology)
        data = snap.normalize_snapshot(release.snapshot)
        if parsed.instance_id:
            record = runtime.repo.instance(ontology.id, parsed.instance_id)
            if record is None:
                return Outcome(ToolOutput.error(f"实例 {parsed.instance_id} 不存在"))
            links = runtime.repo.links_touching([record.id])
            others = runtime.repo.instances_by_ids(
                [
                    link.target_instance_id
                    if link.source_instance_id == record.id
                    else link.source_instance_id
                    for link in links
                ]
            )
            detail = {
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
            return Outcome(ToolOutput.ok(_dump(detail)))
        object_type = _resolve(data["object_types"], parsed.object_type or "")
        if object_type is None:
            return Outcome(
                ToolOutput.error("需要有效的 object_type（ID 或名称），可先调用 OntologyDescribe")
            )
        page = runtime.object_page(
            ontology,
            release,
            str(object_type.get("id")),
            page=1,
            page_size=parsed.limit,
            keyword=parsed.keyword,
            filters=parsed.filters or {},
            source=None,
        )
        rows = [
            {"id": item["id"], "properties": item["properties"], "computed": item["computed"]}
            for item in page["items"]
        ]
        return Outcome(ToolOutput.ok(_dump({"total": page["total"], "items": rows})))


# ---------------------------------------------------------------------------
class OntologyRunActionInput(BaseModel):
    ontology_id: int = Field(description="本体ID")
    action: str = Field(description="动作的 ID 或名称")
    target_instance_id: str | None = Field(default=None, description="目标实例ID（instance_key）")
    parameters: dict[str, Any] = Field(default_factory=dict, description="动作参数")
    dry_run: bool = Field(default=False, description="只校验不执行")


class OntologyRunActionTool(TransactionalTool):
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

    @_guard
    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = OntologyRunActionInput.model_validate(args)
        workspace_id = _workspace(ctx)
        governance = GovernanceService(db)
        ontology = governance.ontologies.get_ontology(workspace_id, parsed.ontology_id)
        release = governance.ontologies.require_release(ontology)
        action = _resolve(snap.normalize_snapshot(release.snapshot)["actions"], parsed.action)
        if action is None:
            return Outcome(
                ToolOutput.error(f"动作 {parsed.action} 不存在，可先调用 OntologyDescribe")
            )
        outcome = governance.run_action(
            workspace_id,
            ontology.id,
            str(action.get("id")),
            parsed.target_instance_id,
            parsed.parameters,
            parsed.dry_run,
            ctx.user_id,
            trigger_source="assistant",
            session_id=ctx.session_id,
        )
        log = outcome.log
        summary = {
            "log_id": log["id"],
            "status": log["status"],
            "effects": log["effects"],
            "validation_errors": log["validation_errors"],
            "error_message": log["error_message"],
        }
        return Outcome(ToolOutput.ok(_dump(summary)))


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


class OntologySentinelTool(TransactionalTool):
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

    @_guard
    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = OntologySentinelInput.model_validate(args)
        workspace_id = _workspace(ctx)
        governance = GovernanceService(db)
        if parsed.operation == "list":
            ontology = governance.ontologies.get_ontology(workspace_id, parsed.ontology_id)
            return Outcome(
                ToolOutput.ok(_dump(governance.runtime.dynamic_sentinel_views(ontology, None)))
            )
        if parsed.operation == "save":
            if not parsed.definition:
                return Outcome(ToolOutput.error("save 需要 definition"))
            view = governance.upsert_dynamic_sentinel(
                workspace_id, parsed.ontology_id, parsed.definition, ctx.user_id, ctx.session_id
            )
            return Outcome(ToolOutput.ok(_dump(view)))
        if not parsed.sentinel_id:
            return Outcome(ToolOutput.error(f"{parsed.operation} 需要 sentinel_id"))
        if parsed.operation == "trial":
            return Outcome(
                ToolOutput.ok(
                    _dump(
                        governance.trial_dynamic_sentinel(
                            workspace_id, parsed.ontology_id, parsed.sentinel_id
                        )
                    )
                )
            )
        view = governance.set_dynamic_sentinel_state(
            workspace_id,
            parsed.ontology_id,
            parsed.sentinel_id,
            parsed.operation == "enable",
            parsed.muted,
        )
        return Outcome(ToolOutput.ok(_dump(view)))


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


class OntologySemanticWriteTool(TransactionalTool):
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

    @_guard
    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = OntologySemanticWriteInput.model_validate(args)
        result = write_semantic(
            db,
            _workspace(ctx),
            parsed.ontology_id,
            parsed.version_id,
            parsed.document_title,
            parsed.document_md,
            parsed.canvas,
            ctx.session_id,
        )
        return Outcome(ToolOutput.ok(_dump(result)))
