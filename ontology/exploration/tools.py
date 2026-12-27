"""业务澄清工具组：读 / 写画布、登记 / 销账澄清问题。

工具直接拿执行器开的会话调用探索服务。只允许在带 active 业务澄清上下文的会话里调用；
没有上下文时运行时不会把它们放进模型可见工具集，执行前仍再校验一次目标仍在编辑中。
业务错误以 AgentException 抛出：执行器记为失败，错误文本（message、error_code、details）回给模型，回合继续。
"""

from __future__ import annotations

import json
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.tool import (
    CONTEXT_LEADS,
    LEAD_ONLY,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)
from ontology.errors import ontology_error
from ontology.exploration import EXPLORATION_KIND
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import diagrams as diagram_ops
from ontology.exploration import service as exploration_service
from ontology.exploration.schemas import ExplorationState
from session.contexts import active_context, register_context_tools
from session.models import SessionContextRecord
from session.service import SessionService


async def _context(
    db: AsyncSession, ctx: ToolContext, *, check_target: bool = True
) -> tuple[SessionContextRecord, UUID]:
    if not ctx.is_context_lead or ctx.turn_id is None:
        raise AgentException.message("业务澄清工具仅供当前轮次的主 Agent 调用", status_code=403)
    if ctx.user_id is None or ctx.workspace_id is None:
        raise AgentException.message("业务澄清工具需要在工作区会话里使用")
    context_id = await SessionService(db).require_turn_context_id(
        ctx.session_id, ctx.turn_id, ctx.user_id, ctx.workspace_id
    )
    context = await active_context(db, ctx.session_id)
    if context is None or context.id != context_id or context.kind != EXPLORATION_KIND:
        raise AgentException.message("本轮业务澄清上下文已失效", status_code=409)
    kind = exploration_service.require_kind()
    if not await kind.can_write(db, context, ctx.user_id, ctx.workspace_id):
        raise AgentException.message("只有会话创建者可以修改业务画布", status_code=403)
    if check_target:
        await kind.resolve_target(db, context, ctx.user_id, ctx.workspace_id)
    return context, ctx.user_id


# ---------------------------------------------------------------------------
class GetCanvasInput(BaseModel):
    kind: str | None = Field(
        default=None,
        description="画布类别：objects / actors / behaviors / events / rules / scenarios / processes；省略时读取全部",
    )
    fields: list[str] | None = Field(
        default=None, description="只返回这些顶层字段；给了 fields 时必须同时给 kind"
    )
    nested_field: str | None = Field(
        default=None,
        description=(
            "仅传字段名并同时指定 kind，例如 kind=objects、nested_field=relations。"
            "objects 支持 attributes、relations，actors 支持 attributes，behaviors 支持 inputs，"
            "processes 支持 steps、branches、metrics"
        ),
    )
    offset: int = Field(default=0, ge=0, description="分页偏移")
    limit: int = Field(default=100, ge=1, le=canvas_ops.MAX_PROJECT_LIMIT, description="每页条数")


class GetCanvasElementsTool(PydanticTool[GetCanvasInput]):
    name = "get_canvas_elements"
    description = (
        "读取业务画布的权威内容。大画布请按 kind、fields 或 nested_field 投影分页读取；"
        "返回 canvas_version，写回时作为 expected_canvas_version。"
        "混合类别结果用 canvas_kind 标记类别，主体和规则的 kind 仍是业务字段。"
        "canvas_kind、element_id、element_name 是只读标记，写入时只传要修改的字段。"
    )
    input_model = GetCanvasInput
    policy = tool_policy(
        "get_canvas_elements",
        "leaf",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GetCanvasInput, ctx: ToolContext) -> str:
        context, _ = await _context(ctx.require_db(), ctx)
        state = ExplorationState.model_validate(context.state or {})
        data = canvas_ops.project_elements(
            state.canvas,
            kind=args.kind,
            fields=args.fields,
            nested_field=args.nested_field,
            offset=args.offset,
            limit=args.limit,
        )
        data["counts"] = canvas_ops.canvas_counts(state.canvas)
        return json.dumps(data, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class UpsertElementsInput(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    kind: str = Field(
        description="画布类别。elements 中的字段取决于 kind",
        json_schema_extra={"enum": list(canvas_ops.CANVAS_KINDS)},
    )
    elements: list[dict[str, Any]] = Field(
        min_length=1,
        description="新增时提供 name；更新时按 id 或已有 name 匹配，只合并本次提供的字段",
    )
    expected_canvas_version: int | None = Field(
        default=None,
        description="传入最近一次读取或写入回执中的 canvas_version，版本冲突时先重读",
    )

    @field_validator("kind")
    @classmethod
    def _validate_kind(cls, kind: str) -> str:
        if kind not in canvas_ops.CANVAS_KINDS:
            raise ValueError(f"画布类别必须是 {' / '.join(canvas_ops.CANVAS_KINDS)}")
        return kind

    @model_validator(mode="after")
    def _validate_patches(self) -> UpsertElementsInput:
        # 审核与执行各自经过本模型，防止 PreToolUse 改写后的补丁绕过锁前校验。
        canvas_ops.validate_element_patches(self.kind, self.elements)
        return self


class UpsertElementsTool(PydanticTool[UpsertElementsInput]):
    name = "upsert_elements"
    description = (
        "增量写入业务画布元素。新增时提供 name；更新时按 id 或已有 name 匹配，只合并提供的字段。"
        "子项（属性 / 关系 / 步骤等）按 id、自然键合并，传 [] 清空，"
        '删除子项传 {"id":1,"_delete":true}。'
        "新增属性示例："
        '{"name":"customer_id","display_name":"客户编号","type_hint":"string","required":true}。'
        "enum 类型用 enum 数组声明至少两个选项，notes 填业务约束。key_attribute 引用字段的英文 name。"
        '对象关系示例：{"target":"material","name":"supplies","cardinality":"many-to-many"}。'
        '流程步骤示例：{"seq":1,"name":"发起采购","actor":"buyer"}，'
        "display_name 和 description 属于流程本身。"
    )
    input_model = UpsertElementsInput
    policy = tool_policy(
        "upsert_elements",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    @property
    def parameters(self) -> dict[str, Any]:
        schema = UpsertElementsInput.model_json_schema()
        schema["properties"]["elements"]["items"] = {"type": "object"}
        return schema | canvas_ops.element_patch_schema()

    def normalize_arguments(self, arguments: dict[str, Any]) -> dict[str, Any]:
        try:
            args = UpsertElementsInput.model_validate(arguments)
        except ValidationError as exc:
            errors = exc.errors(include_url=False, include_input=False, include_context=False)
            details = {"errors": errors[:20], "error_count": len(errors)}
            raise ontology_error(
                "exploration_canvas_invalid",
                "画布写入参数不合法，请按字段修正后重试",
                details,
            ) from exc
        return args.model_dump(mode="json", exclude_none=True)

    async def run(self, args: UpsertElementsInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context, _ = await _context(db, ctx)
        # 先读取加锁后的 revision，再按调用方预期版本合并。
        await db.refresh(context, with_for_update={"key_share": True})
        state = ExplorationState.model_validate(context.state or {})
        original = canvas_ops.normalize_canvas(state.canvas)
        before = {item["id"]: item for item in original[args.kind]}
        merged = canvas_ops.merge_elements(
            state.canvas,
            args.kind,
            args.elements,
            expected_revision=args.expected_canvas_version,
        )
        saved = await exploration_service.save_canvas(db, context, merged)
        after = {item["id"]: item for item in saved[args.kind]}
        changed = [key for key in before.keys() & after.keys() if before[key] != after[key]]
        payload = {
            "canvas_version": saved["revision"],
            "kind": args.kind,
            "created_ids": sorted(after.keys() - before.keys()),
            "updated_ids": sorted(changed),
            "counts": canvas_ops.canvas_counts(saved),
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class RemoveElementsInput(BaseModel):
    kind: str = Field(description="画布类别")
    ids: list[int | str] = Field(min_length=1, description="要移除的元素 id 或 name")
    expected_canvas_version: int | None = Field(
        default=None, description="读取时的 canvas_version"
    )


class RemoveElementsTool(PydanticTool[RemoveElementsInput]):
    name = "remove_elements"
    description = "按 id 或 name 移除画布元素；返回新 canvas_version 与被移除的元素 id。"
    input_model = RemoveElementsInput
    policy = tool_policy(
        "remove_elements",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: RemoveElementsInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context, _ = await _context(db, ctx)
        await db.refresh(context, with_for_update={"key_share": True})
        state = ExplorationState.model_validate(context.state or {})
        canvas, removed = canvas_ops.remove_elements(
            state.canvas,
            args.kind,
            args.ids,
            expected_revision=args.expected_canvas_version,
        )
        if removed:
            canvas = await exploration_service.save_canvas(db, context, canvas)
        payload = {
            "canvas_version": canvas["revision"],
            "kind": args.kind,
            "removed_ids": removed,
            "counts": canvas_ops.canvas_counts(canvas),
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
async def _read_review_context(db: AsyncSession, ctx: ToolContext) -> SessionContextRecord:
    """账本和草稿明细包含历史决定，按本次身份重新核对工作区读权限。"""
    context, user_id = await _context(db, ctx)
    assert ctx.workspace_id is not None
    await AuthorizationService(db).require(ctx.workspace_id, user_id, Permission.ONTOLOGY_READ)
    return context


class GetExplorationQuestionsInput(BaseModel):
    question_id: UUID | None = Field(default=None, description="指定账本问题 ID，核对完整候选和答案")
    status: Literal["open", "resolved", "dismissed"] | None = Field(
        default=None, description="按状态筛选，省略时含已回答的历史问题",
    )
    offset: int = Field(default=0, ge=0, description="分页偏移")
    limit: int = Field(default=10, ge=1, le=50, description="每页问题数")


class GetExplorationQuestionsTool(PydanticTool[GetExplorationQuestionsInput]):
    name = "get_exploration_questions"
    description = (
        "只读重查当前画布的澄清账本，含原问题、目标、原序候选、答案和状态。"
        "gate_issue 表示已回答但画布尚未落实的阻塞项。核对 ID 和选项后再处理指代。"
    )
    input_model = GetExplorationQuestionsInput
    policy = tool_policy(
        "get_exploration_questions",
        "leaf",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GetExplorationQuestionsInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context = await _read_review_context(db, ctx)
        state = ExplorationState.model_validate(context.state)
        canvas = canvas_ops.normalize_canvas(state.canvas)
        readiness, rows = await exploration_service.question_ledger(db, context.id, canvas)
        if args.question_id is not None:
            rows = [row for row in rows if row["id"] == str(args.question_id)]
        if args.status is not None:
            rows = [row for row in rows if row["status"] == args.status]
        end = args.offset + args.limit
        payload = {
            "canvas_version": canvas["revision"],
            "ready": readiness["ready"],
            "blocking_count": readiness["blocking_count"],
            "total": len(rows),
            "next_offset": end if end < len(rows) else None,
            "items": rows[args.offset:end],
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


class QuestionInput(BaseModel):
    question: str = Field(min_length=1, max_length=4000, description="要问清楚的问题")
    kind: Literal["blocking", "advisory"] = Field(
        default="advisory", description="blocking 阻塞生成 / advisory 建议"
    )
    target: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "指明画布类别 kind、元素 id 或 name、待落实字段 field。"
            "例如 objects 的 Order.amount 用 name=Order、field=amount，"
            "主键用 key_attribute，枚举用 status.enum，规则用 rules 和 statement。"
        ),
    )
    options: list[str] = Field(default_factory=list, description="候选答案，前端可点选")
    suggestion: str = Field(default="", description="助手建议答案")


class RaiseQuestionsInput(BaseModel):
    questions: list[QuestionInput] = Field(min_length=1, description="要登记的问题")


class RaiseQuestionsTool(PydanticTool[RaiseQuestionsInput]):
    name = "raise_questions"
    description = (
        "登记需要追踪的新问题，按归一化问题文本、级别和目标去重。"
        "重复登记会重新打开已回答的问题并清除答案，仅在用户明确更正时这样做。"
        "找回问题和候选请用 get_exploration_questions。需要用户决定时另行提问。"
    )
    input_model = RaiseQuestionsInput
    policy = tool_policy(
        "raise_questions",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: RaiseQuestionsInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context, _ = await _context(db, ctx)
        records = await exploration_service.raise_questions(
            db, context, [item.model_dump() for item in args.questions]
        )
        items = [
            {
                "id": record.id,
                "kind": record.kind,
                "question": record.question,
                "status": record.status,
            }
            for record in records
        ]
        return json.dumps(items, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class AnswerInput(BaseModel):
    id: UUID = Field(description="问题ID")
    answer: str = Field(min_length=1, max_length=4000, description="答案")


class ResolveQuestionsInput(BaseModel):
    answers: list[AnswerInput] = Field(min_length=1, description="要销账的问题与答案")


class ResolveQuestionsTool(PydanticTool[ResolveQuestionsInput]):
    name = "resolve_questions"
    description = (
        "按原问题 ID 记录用户的明确决定，保留金额、比较符和单位。"
        "记录答案不会自动修改画布。需要落实时继续核对目标字段和适用规则。"
    )
    input_model = ResolveQuestionsInput
    policy = tool_policy(
        "resolve_questions",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ResolveQuestionsInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context, user_id = await _context(db, ctx)
        records = await exploration_service.resolve_questions(
            db,
            context,
            user_id,
            [item.model_dump() for item in args.answers],
        )
        items = [
            {
                "id": record.id,
                "status": record.status,
                "answer": record.answer,
            }
            for record in records
        ]
        return json.dumps(items, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class GenerateDocumentInput(BaseModel):
    title: str | None = Field(
        default=None, max_length=200, description="文档标题；省略时用本体与版本名"
    )
    force: bool = Field(
        default=False,
        description="质量门未过也生成；会记录未过的门。只有用户明确要求先出文档时才用",
    )


class GenerateDocumentTool(PydanticTool[GenerateDocumentInput]):
    name = "generate_document"
    description = (
        "把当前业务画布确定性渲染成需求文档。质量门全部通过才允许生成；"
        "force=true 只在用户明确要求带缺陷先出文档时使用，并会记录未过的门。"
    )
    input_model = GenerateDocumentInput
    policy = tool_policy(
        "generate_document",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GenerateDocumentInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context, user_id = await _context(db, ctx)
        item = await exploration_service.generate_document(
            db, context, user_id, args.title, args.force
        )
        return json.dumps(item.model_dump(mode="json"), ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class ShowDiagramInput(BaseModel):
    kind: Literal["er", "flow", "state", "sequence"] = Field(
        default="er", description="图种类：er 对象关系 / flow 流程 / state 状态机 / sequence 场景时序"
    )
    name: str | None = Field(
        default=None,
        description="要画的流程、场景或对象名；同类只有一个时可省略",
    )


class ShowDiagramTool(PydanticTool[ShowDiagramInput]):
    name = "show_diagram"
    description = (
        "从业务画布确定性渲染 Mermaid 图，用于在回复里向用户展示对象关系、流程、状态机或场景时序。"
        "同一份画布永远得到同一段代码，不调用模型。"
    )
    input_model = ShowDiagramInput
    policy = tool_policy(
        "show_diagram",
        "leaf",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ShowDiagramInput, ctx: ToolContext) -> str:
        context, _ = await _context(ctx.require_db(), ctx)
        state = ExplorationState.model_validate(context.state or {})
        payload = {
            "kind": args.kind,
            "name": args.name,
            "mermaid": diagram_ops.render(state.canvas, args.kind, args.name),
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class GenerateDraftInput(BaseModel):
    document_id: UUID | None = Field(
        default=None,
        description="基于哪份文档生成；省略时用最新 current 文档",
    )


class GenerateDraftTool(PydanticTool[GenerateDraftInput]):
    name = "generate_draft"
    description = (
        "把当前业务画布确定性转换为草稿留档，准备写入绑定的本体编辑中草稿版本。"
        "质量门通过并确认文档版本后生成。使用 get_draft_detail 审阅明细，生成不会自动应用。"
    )
    input_model = GenerateDraftInput
    policy = tool_policy(
        "generate_draft",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GenerateDraftInput, ctx: ToolContext) -> str:
        if ctx.workspace_id is None:
            raise AgentException.message("生成草稿需要在工作区会话里使用")
        db = ctx.require_db()
        context, user_id = await _context(db, ctx, check_target=False)
        item = await exploration_service.generate_draft(
            db, context, user_id, args.document_id, workspace_id=ctx.workspace_id
        )
        payload = {
            "draft_id": item.id,
            "version": item.version,
            "document_id": item.document_id,
            "stale": item.stale,
            "created_count": item.created_count,
            "skipped_count": item.skipped_count,
            "warning_count": item.warning_count,
            "conflict_count": item.conflict_count,
            "status": item.status,
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class GetDraftDetailInput(BaseModel):
    draft_id: UUID = Field(description="生成草稿回执中的 draft_id")
    section: Literal["created_items", "skipped_items", "warnings", "conflicts"] = Field(
        default="created_items", description="查看新增候选、跳过项、警告或冲突",
    )
    offset: int = Field(default=0, ge=0, description="分页偏移")
    limit: int = Field(default=30, ge=1, le=100, description="每页条数")


class GetDraftDetailTool(PydanticTool[GetDraftDetailInput]):
    name = "get_draft_detail"
    description = (
        "分页审阅当前画布的草稿，核对状态、画布是否过期和各类计数。"
        "只有 created_items 的 target_id 可用于选择，dependency_ids 是直接依赖，"
        "不能自行扩大用户选择。冲突为生成时的记录，应用前仍会重新检查。"
    )
    input_model = GetDraftDetailInput
    policy = tool_policy(
        "get_draft_detail",
        "leaf",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GetDraftDetailInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context = await _read_review_context(db, ctx)
        draft = await exploration_service.draft_detail(db, context, args.draft_id)
        section = getattr(draft, args.section)
        end = args.offset + args.limit
        items = section[args.offset:end]
        if args.section == "created_items":
            # 仅投影转换器生成的直接引用，不返回整份快照和原始业务文档。
            references = (
                "object_type_id", "source_object_type_id", "target_object_type_id",
                "target_action_id",
            )
            elements = {item["id"]: item for group in draft.snapshot.values() for item in group}
            projected = []
            for candidate in items:
                element = elements.get(candidate["target_id"], {})
                dependencies = [element[key] for key in references if element.get(key)]
                projected.append({**candidate, "dependency_ids": list(dict.fromkeys(dependencies))})
            items = projected
        payload = {
            "draft_id": draft.id,
            "version": draft.version,
            "document_id": draft.document_id,
            "status": draft.status,
            "stale": draft.stale,
            "created_count": draft.created_count,
            "skipped_count": draft.skipped_count,
            "warning_count": draft.warning_count,
            "conflict_count": draft.conflict_count,
            "section": args.section,
            "total": len(section),
            "next_offset": end if end < len(section) else None,
            "items": items,
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


class ApplyDraftInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    draft_id: UUID = Field(description="要应用的草稿ID")
    selected_ids: list[str] = Field(
        default_factory=list,
        description=(
            "部分应用必须逐项传 get_draft_detail 核实的 target_id。"
            "省略或空列表表示全选，无法确定选择时不要调用。"
        ),
    )
    confirm: bool = Field(
        default=False,
        description="用户已明确确认应用草稿后才传 true；false 时不会写入本体",
    )


class ApplyDraftTool(PydanticTool[ApplyDraftInput]):
    name = "apply_draft"
    description = (
        "把指定草稿合并到绑定的本体编辑中草稿版本。此操作会修改本体模型，"
        "必须先向用户说明新增、跳过、警告和冲突。部分应用仅筛选版本结构，仍会保存完整需求文档和画布。"
        "取得用户明确确认并通过工具审批后才传 confirm=true。applied_ids 和 applied_count 为实际结构变更，"
        "created_count 等为整份草稿统计。应用后仍需在本体工作台试跑或发布才会生效。"
    )
    input_model = ApplyDraftInput
    policy = tool_policy(
        "apply_draft",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        requires_approval=True,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplyDraftInput, ctx: ToolContext) -> str:
        if not args.confirm:
            raise AgentException.message(
                "应用草稿前必须先向用户说明变更并取得明确确认；确认后请将 confirm=true 重试。"
            )
        if ctx.workspace_id is None:
            raise AgentException.message("应用草稿需要在工作区会话里使用")
        db = ctx.require_db()
        context, user_id = await _context(db, ctx, check_target=False)
        item = await exploration_service.apply_draft(
            db,
            context,
            user_id,
            ctx.workspace_id,
            args.draft_id,
            args.selected_ids or None,
        )
        # 服务在同一事务内已核对每个所选 ID，未知 ID、依赖不全或冲突均不会返回成功。
        applied_ids = set(args.selected_ids)
        if not applied_ids:
            applied_ids = {row["id"] for group in item.snapshot.values() for row in group}
        payload = {
            "status": item.status,
            "draft_id": item.id,
            "target_version_id": item.target_version_id,
            "applied_ids": sorted(applied_ids),
            "applied_count": len(applied_ids),
            "created_count": item.created_count,
            "skipped_count": item.skipped_count,
            "warning_count": item.warning_count,
            "conflict_count": item.conflict_count,
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# 上下文激活时由 runtime/turn_config.py 注入回合；不进入平台默认工具集。
_EXPLORATION_CONTEXT_TOOLS = (
    GetCanvasElementsTool(),
    GetExplorationQuestionsTool(),
    GetDraftDetailTool(),
    UpsertElementsTool(),
    RemoveElementsTool(),
    RaiseQuestionsTool(),
    ResolveQuestionsTool(),
    GenerateDocumentTool(),
    ShowDiagramTool(),
    GenerateDraftTool(),
    ApplyDraftTool(),
)
register_context_tools(EXPLORATION_KIND, _EXPLORATION_CONTEXT_TOOLS)
