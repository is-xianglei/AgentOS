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

from core.errors import AgentException
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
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


async def _context(
    db: AsyncSession, ctx: ToolContext, *, check_target: bool = True
) -> tuple[SessionContextRecord, UUID]:
    if ctx.user_id is None or ctx.workspace_id is None:
        raise AgentException.message("业务澄清工具需要在工作区会话里使用")
    context = await active_context(db, ctx.session_id)
    if context is None or context.kind != EXPLORATION_KIND:
        raise AgentException.message("当前会话没有活跃的业务澄清上下文")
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


class GetCanvasElementsTool(PydanticTool):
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
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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
        description="读取时的 canvas_version；同一回合内连续写入可省略",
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


class UpsertElementsTool(PydanticTool):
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
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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
        before = {int(item["id"]) for item in state.canvas.get(args.kind) or []}
        merged = canvas_ops.merge_elements(
            state.canvas,
            args.kind,
            args.elements,
            expected_revision=args.expected_canvas_version,
        )
        saved = await exploration_service.save_canvas(db, context, merged)
        after = {int(item["id"]) for item in saved[args.kind]}
        payload = {
            "canvas_version": saved["revision"],
            "kind": args.kind,
            "created_ids": sorted(after - before),
            "updated_ids": sorted(after & before),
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


class RemoveElementsTool(PydanticTool):
    name = "remove_elements"
    description = "按 id 或 name 移除画布元素；返回新 canvas_version 与被移除的元素 id。"
    input_model = RemoveElementsInput
    policy = tool_policy(
        "remove_elements",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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
class QuestionInput(BaseModel):
    question: str = Field(min_length=1, max_length=4000, description="要问清楚的问题")
    kind: Literal["blocking", "advisory"] = Field(
        default="advisory", description="blocking 阻塞生成 / advisory 建议"
    )
    target: dict[str, Any] = Field(
        default_factory=dict, description="指向的画布元素：kind / id / name"
    )
    options: list[str] = Field(default_factory=list, description="候选答案，前端可点选")
    suggestion: str = Field(default="", description="助手建议答案")


class RaiseQuestionsInput(BaseModel):
    questions: list[QuestionInput] = Field(min_length=1, description="要登记的问题")


class RaiseQuestionsTool(PydanticTool):
    name = "raise_questions"
    description = (
        "把需要跨回合追踪的澄清问题登记到账本；同一问题按归一化文本与目标去重。"
        "必须停下来等人回答的用 AskUserQuestion，不要用这个工具。"
    )
    input_model = RaiseQuestionsInput
    policy = tool_policy(
        "raise_questions",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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


class ResolveQuestionsTool(PydanticTool):
    name = "resolve_questions"
    description = "回答账本里的澄清问题并销账；答案必须具体，不能写「已确认」这类空话。"
    input_model = ResolveQuestionsInput
    policy = tool_policy(
        "resolve_questions",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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


class GenerateDocumentTool(PydanticTool):
    name = "generate_document"
    description = (
        "把当前业务画布确定性渲染成需求文档。质量门全部通过才允许生成；"
        "force=true 只在用户明确要求带缺陷先出文档时使用，并会记录未过的门。"
    )
    input_model = GenerateDocumentInput
    policy = tool_policy(
        "generate_document",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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


class ShowDiagramTool(PydanticTool):
    name = "show_diagram"
    description = (
        "从业务画布确定性渲染 Mermaid 图，用于在回复里向用户展示对象关系、流程、状态机或场景时序。"
        "同一份画布永远得到同一段代码，不调用模型。"
    )
    input_model = ShowDiagramInput
    policy = tool_policy(
        "show_diagram",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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


class GenerateDraftTool(PydanticTool):
    name = "generate_draft"
    description = (
        "把当前业务画布确定性转换为草稿留档，准备写入绑定的本体编辑中草稿版本。"
        "要求质量门全部通过且需求文档未过期。生成后需要调用应用接口或由用户在需求文档视图里审阅后点击应用。"
    )
    input_model = GenerateDraftInput
    policy = tool_policy(
        "generate_draft",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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
            "created_count": item.created_count,
            "skipped_count": item.skipped_count,
            "warning_count": item.warning_count,
            "conflict_count": item.conflict_count,
            "status": item.status,
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class ApplyDraftInput(BaseModel):
    draft_id: UUID = Field(description="要应用的草稿ID")
    selected_ids: list[str] = Field(
        default_factory=list,
        description="要应用的元素 target_id 白名单；空列表表示全部应用",
    )
    confirm: bool = Field(
        default=False,
        description="用户已明确确认应用草稿后才传 true；false 时不会写入本体",
    )


class ApplyDraftTool(PydanticTool):
    name = "apply_draft"
    description = (
        "把指定草稿合并到绑定的本体编辑中草稿版本。此操作会修改本体模型，"
        "必须先向用户说明新增、跳过、警告和冲突，再取得用户明确确认并通过工具审批；"
        "只有 confirm=true 才会实际写入。应用后仍需在本体工作台试跑或发布才会生效。"
    )
    input_model = ApplyDraftInput
    policy = tool_policy(
        "apply_draft",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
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
        payload = {
            "status": item.status,
            "draft_id": item.id,
            "target_version_id": item.target_version_id,
            "created_count": item.created_count,
            "skipped_count": item.skipped_count,
            "warning_count": item.warning_count,
            "conflict_count": item.conflict_count,
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# 上下文激活时由 runtime/turn_config.py 注入回合；不进入平台默认工具集。
_EXPLORATION_CONTEXT_TOOLS = (
    GetCanvasElementsTool(),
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
