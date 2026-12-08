"""业务澄清工具组：读 / 写画布、登记 / 销账澄清问题。

读写各经 ``ctx.read`` / ``ctx.write`` 走一次短事务。只允许在带 active 业务澄清上下文的会话里调用；
没有上下文时运行时不会把它们放进模型可见工具集，执行前仍再校验一次目标仍在编辑中。
业务错误按工具错误文本返回，回合继续；基础设施错误照常抛出。
"""

from __future__ import annotations

import json
from typing import Any, Literal

from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from core.errors import AgentException
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    ToolOutput,
    tool_policy,
)
from ontology.exploration import EXPLORATION_KIND
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import diagrams as diagram_ops
from ontology.exploration import service as exploration_service
from ontology.exploration.schemas import ExplorationState
from session.contexts import active_context, register_context_tools


def _dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


class _ExplorationTool(PydanticTool):
    """业务澄清工具：业务错误按工具错误文本返回，回合继续；基础设施错误照常抛出。"""

    async def execute(self, arguments: dict[str, Any], ctx: ToolContext) -> ToolOutput:
        try:
            return await super().execute(arguments, ctx)
        except AgentException as exc:
            code = f"[{exc.code}] " if exc.code else ""
            return ToolOutput.error(f"{code}{exc.message}")


def _context(db: Session, ctx: ToolContext):
    if ctx.session_id is None or ctx.user_id is None or ctx.workspace_id is None:
        raise AgentException.message("业务澄清工具需要在工作区会话里使用")
    context = active_context(db, ctx.session_id)
    if context is None or context.kind != EXPLORATION_KIND:
        raise AgentException.message("当前会话没有活跃的业务澄清上下文")
    kind = exploration_service.require_kind()
    if not kind.can_write(db, context, ctx.user_id, ctx.workspace_id):
        raise AgentException.message("只有会话创建者可以修改业务画布", status_code=403)
    kind.resolve_target(db, context, ctx.user_id, ctx.workspace_id)
    return context


def _state(context: Any) -> ExplorationState:
    return ExplorationState.model_validate(context.state or {})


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
        description="读取大元素的子项：objects 的 attributes / relations，processes 的 steps / branches / metrics",
    )
    offset: int = Field(default=0, ge=0, description="分页偏移")
    limit: int = Field(default=100, ge=1, le=canvas_ops.MAX_PROJECT_LIMIT, description="每页条数")


def get_canvas(
    db: Session,
    ctx: ToolContext,
    kind: str | None,
    fields: list[str] | None,
    nested_field: str | None,
    offset: int,
    limit: int,
) -> dict[str, Any]:
    context = _context(db, ctx)
    state = _state(context)
    data = canvas_ops.project_elements(
        state.canvas,
        kind=kind,
        fields=fields,
        nested_field=nested_field,
        offset=offset,
        limit=limit,
    )
    data["counts"] = canvas_ops.canvas_counts(state.canvas)
    return data


class GetCanvasElementsTool(_ExplorationTool):
    name = "get_canvas_elements"
    description = (
        "读取业务画布的权威内容。大画布请按 kind、fields 或 nested_field 投影分页读取；"
        "返回 canvas_version，写回时作为 expected_canvas_version。"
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
        data = await ctx.require_read()(
            get_canvas,
            ctx,
            args.kind,
            args.fields,
            args.nested_field,
            args.offset,
            args.limit,
        )
        return _dump(data)


# ---------------------------------------------------------------------------
class UpsertElementsInput(BaseModel):
    kind: str = Field(description="画布类别：objects / actors / behaviors / events / rules / scenarios / processes")
    elements: list[dict[str, Any]] = Field(
        min_length=1, description="要写入的元素；按 id、其次 name 匹配已有元素，只合并本次提供的字段"
    )
    expected_canvas_version: int | None = Field(
        default=None,
        description="读取时的 canvas_version；同一回合内连续写入可省略",
    )


def upsert_elements(
    db: Session,
    ctx: ToolContext,
    kind: str,
    elements: list[dict[str, Any]],
    expected_canvas_version: int | None,
) -> dict[str, Any]:
    context = _context(db, ctx)
    state = _state(context)
    before = {int(item["id"]) for item in state.canvas.get(kind) or []}
    merged = canvas_ops.merge_elements(
        state.canvas,
        kind,
        elements,
        expected_revision=expected_canvas_version,
    )
    saved = exploration_service.save_canvas(db, context, merged)
    after = {int(item["id"]) for item in saved[kind]}
    return {
        "canvas_version": saved["revision"],
        "kind": kind,
        "created_ids": sorted(after - before),
        "updated_ids": sorted(after & before),
        "counts": canvas_ops.canvas_counts(saved),
    }


class UpsertElementsTool(_ExplorationTool):
    name = "upsert_elements"
    description = (
        "增量写入业务画布元素。按 id 或 name 匹配已有元素，只合并提供的字段；"
        "子项（属性 / 关系 / 步骤等）按 id、自然键合并，显式传 [] 才清空，删除单个子项用 {id, _delete: true}。"
    )
    input_model = UpsertElementsInput
    policy = tool_policy(
        "upsert_elements",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: UpsertElementsInput, ctx: ToolContext) -> str:
        result = await ctx.require_write()(
            upsert_elements,
            ctx,
            args.kind,
            args.elements,
            args.expected_canvas_version,
        )
        return _dump(result)


# ---------------------------------------------------------------------------
class RemoveElementsInput(BaseModel):
    kind: str = Field(description="画布类别")
    ids: list[int | str] = Field(min_length=1, description="要移除的元素 id 或 name")
    expected_canvas_version: int | None = Field(
        default=None, description="读取时的 canvas_version"
    )


def remove_elements(
    db: Session,
    ctx: ToolContext,
    kind: str,
    ids: list[int | str],
    expected_canvas_version: int | None,
) -> dict[str, Any]:
    context = _context(db, ctx)
    state = _state(context)
    canvas, removed = canvas_ops.remove_elements(
        state.canvas,
        kind,
        ids,
        expected_revision=expected_canvas_version,
    )
    if removed:
        canvas = exploration_service.save_canvas(db, context, canvas)
    return {
        "canvas_version": canvas["revision"],
        "kind": kind,
        "removed_ids": removed,
        "counts": canvas_ops.canvas_counts(canvas),
    }


class RemoveElementsTool(_ExplorationTool):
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
        result = await ctx.require_write()(
            remove_elements,
            ctx,
            args.kind,
            args.ids,
            args.expected_canvas_version,
        )
        return _dump(result)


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


def raise_questions(
    db: Session, ctx: ToolContext, questions: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    context = _context(db, ctx)
    records = exploration_service.raise_questions(db, context, questions)
    return [
        {
            "id": record.id,
            "kind": record.kind,
            "question": record.question,
            "status": record.status,
        }
        for record in records
    ]


class RaiseQuestionsTool(_ExplorationTool):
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
        records = await ctx.require_write()(
            raise_questions, ctx, [item.model_dump() for item in args.questions]
        )
        return _dump(records)


# ---------------------------------------------------------------------------
class AnswerInput(BaseModel):
    id: int = Field(gt=0, description="问题ID")
    answer: str = Field(min_length=1, max_length=4000, description="答案")


class ResolveQuestionsInput(BaseModel):
    answers: list[AnswerInput] = Field(min_length=1, description="要销账的问题与答案")


def resolve_questions(
    db: Session, ctx: ToolContext, answers: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    context = _context(db, ctx)
    records = exploration_service.resolve_questions(
        db,
        context,
        int(ctx.user_id or 0),
        answers,
    )
    return [
        {
            "id": record.id,
            "status": record.status,
            "answer": record.answer,
        }
        for record in records
    ]


class ResolveQuestionsTool(_ExplorationTool):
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
        records = await ctx.require_write()(
            resolve_questions, ctx, [item.model_dump() for item in args.answers]
        )
        return _dump(records)


# ---------------------------------------------------------------------------
class GenerateDocumentInput(BaseModel):
    title: str | None = Field(
        default=None, max_length=200, description="文档标题；省略时用本体与版本名"
    )
    force: bool = Field(
        default=False,
        description="质量门未过也生成；会记录未过的门。只有用户明确要求先出文档时才用",
    )


def generate_document(
    db: Session, ctx: ToolContext, title: str | None, force: bool
) -> dict[str, Any]:
    context = _context(db, ctx)
    item = exploration_service.generate_document(db, context, int(ctx.user_id or 0), title, force)
    return item.model_dump(mode="json")


class GenerateDocumentTool(_ExplorationTool):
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
        item = await ctx.require_write()(generate_document, ctx, args.title, args.force)
        return _dump(item)


# ---------------------------------------------------------------------------
class ShowDiagramInput(BaseModel):
    kind: Literal["er", "flow", "state", "sequence"] = Field(
        default="er", description="图种类：er 对象关系 / flow 流程 / state 状态机 / sequence 场景时序"
    )
    name: str | None = Field(
        default=None,
        description="要画的流程、场景或对象名；同类只有一个时可省略",
    )


def show_diagram(db: Session, ctx: ToolContext, kind: str, name: str | None) -> dict[str, Any]:
    context = _context(db, ctx)
    state = _state(context)
    code = diagram_ops.render(state.canvas, kind, name)
    return {
        "kind": kind,
        "name": name,
        "mermaid": code,
    }


class ShowDiagramTool(_ExplorationTool):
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
        result = await ctx.require_read()(show_diagram, ctx, args.kind, args.name)
        return _dump(result)


# ---------------------------------------------------------------------------
class GenerateDraftInput(BaseModel):
    document_id: int | None = Field(
        default=None,
        gt=0,
        description="基于哪份文档生成；省略时用最新 current 文档",
    )


def generate_draft(
    db: Session, ctx: ToolContext, document_id: int | None
) -> dict[str, Any]:
    context = _context(db, ctx)
    item = exploration_service.generate_draft(db, context, int(ctx.user_id or 0), document_id)
    return {
        "version": item.version,
        "created_count": item.created_count,
        "skipped_count": item.skipped_count,
        "warning_count": item.warning_count,
        "conflict_count": item.conflict_count,
        "status": item.status,
    }


class GenerateDraftTool(_ExplorationTool):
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
        summary = await ctx.require_write()(generate_draft, ctx, args.document_id)
        return _dump(summary)


# ---------------------------------------------------------------------------
class ApplyDraftInput(BaseModel):
    draft_id: int = Field(gt=0, description="要应用的草稿ID")
    selected_ids: list[str] = Field(
        default_factory=list,
        description="要应用的元素 target_id 白名单；空列表表示全部应用",
    )
    confirm: bool = Field(
        default=False,
        description="用户已明确确认应用草稿后才传 true；false 时不会写入本体",
    )


class ApplyDraftTool(_ExplorationTool):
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
        summary = await ctx.require_write()(
            apply_draft,
            ctx,
            ctx.workspace_id,
            args.draft_id,
            args.selected_ids or None,
        )
        return _dump(summary)


def apply_draft(
    db: Session,
    ctx: ToolContext,
    workspace_id: int,
    draft_id: int,
    selected_ids: list[str] | None,
) -> dict[str, Any]:
    context = _context(db, ctx)
    item = exploration_service.apply_draft(
        db,
        context,
        int(ctx.user_id or 0),
        workspace_id,
        draft_id,
        selected_ids,
    )
    return {
        "status": item.status,
        "draft_id": item.id,
        "target_version_id": item.target_version_id,
        "created_count": item.created_count,
        "skipped_count": item.skipped_count,
        "warning_count": item.warning_count,
        "conflict_count": item.conflict_count,
    }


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
