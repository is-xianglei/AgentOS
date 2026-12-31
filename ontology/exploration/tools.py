"""业务澄清工具组：读 / 写画布、登记 / 销账澄清问题。

工具直接拿执行器开的会话调用探索服务。只允许在带 active 业务澄清上下文的会话里调用；
没有上下文时运行时不会把它们放进模型可见工具集，执行前仍再校验一次目标仍在编辑中。
业务错误以 AgentException 抛出：执行器记为失败，错误文本（message、error_code、details）回给模型，回合继续。
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from functools import partial
from typing import Any, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    ValidationError,
    field_validator,
    model_validator,
)
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.app.ports import ModelResolver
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
from ontology.exploration import gates as gate_ops
from ontology.exploration import service as exploration_service
from ontology.exploration.answer_gates import answered_question_issue, validate_question_target
from ontology.exploration.draft_dependencies import dependency_ids
from ontology.exploration.mapping_schemas import MappingPlan
from ontology.exploration.mapping_service import ExplorationMappingService
from ontology.exploration.mapping_trial import run_mapping_trial
from ontology.exploration.schemas import ExplorationState
from ontology.snapshot import canonical_json, sha256_text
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
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    kind: str | None = Field(
        default=None,
        description="画布类别：objects / actors / behaviors / events / rules / scenarios / processes；省略时读取全部",
        json_schema_extra={"enum": [*canvas_ops.CANVAS_KINDS, None]},
    )
    element_id: int | None = Field(default=None, ge=1, description="指定 kind 后按元素 ID 精确筛选")
    element_name: str | None = Field(
        default=None, min_length=1, max_length=120, description="指定 kind 后按元素技术名精确筛选",
    )
    fields: list[str] | None = Field(
        default=None, description="只返回这些顶层字段；给了 fields 时必须同时给 kind"
    )
    nested_field: str | None = Field(
        default=None,
        description=(
            "仅传字段名并同时指定 kind，例如 kind=objects、nested_field=relations。"
            "objects 支持 attributes、relations，actors 支持 attributes，behaviors 支持 inputs，"
            "processes 支持 steps、branches、metrics，scenarios 支持 branches、metrics。"
            "场景中的旧文本子项以 text 返回"
        ),
    )
    offset: int = Field(default=0, ge=0, description="分页偏移")
    limit: int = Field(default=100, ge=1, le=canvas_ops.MAX_PROJECT_LIMIT, description="每页条数")
    include_unchanged: bool = Field(
        default=False, description="上次结果被截断或缺失时传 true 重取同一页内容",
    )


class GetCanvasElementsTool(PydanticTool[GetCanvasInput]):
    name = "get_canvas_elements"
    description = (
        "读取业务画布，按 kind 和 element_id 或 element_name 定位，fields 或 nested_field 投影分页。"
        "同轮相同查询的内容未变时复用此前结果，检查质量问题请用 get_canvas_diagnostics。"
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
            element_id=args.element_id,
            element_name=args.element_name,
        )
        data["counts"] = canvas_ops.canvas_counts(state.canvas)
        end = args.offset + args.limit
        data["next_offset"] = end if end < data["total"] else None
        # 执行器在一轮工具批次间复用会话。只保存回执指纹，重新授权并读到相同结果后才省略正文。
        scope = (ctx.turn_id, ctx.session_id, context.id, data["canvas_version"])
        info = ctx.require_db().info
        if info.get("exploration_read_scope") != scope:
            info["exploration_read_scope"] = scope
            info["exploration_reads"] = {}
        reads = info["exploration_reads"]
        query = args.model_dump(exclude={"include_unchanged"})
        signature = sha256_text(canonical_json([query, data]))
        reads[signature] = reads.get(signature, 0) + 1
        if reads[signature] > 1 and not args.include_unchanged:
            data.pop("items")
            data["unchanged"] = True
            data["read_count"] = reads[signature]
            data["guidance"] = (
                "本轮同一页已返回，内容无变化。请复用上次结果，用 get_canvas_diagnostics "
                "定位问题。若先前内容被截断，可缩小投影或传 include_unchanged=true。"
            )
        return json.dumps(data, ensure_ascii=False, default=str)


def _canvas_issues(
    readiness: dict[str, Any], severity: str, gate: str | None = None,
) -> list[dict[str, Any]]:
    items = []
    for group in readiness["gates"]:
        if gate is not None and gate != group["key"]:
            continue
        for issue in group[severity]:
            items.append({"gate": group["key"], "severity": severity, **issue})
    return items


class GetCanvasDiagnosticsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    gate: str | None = Field(
        default=None, description="仅查看指定质量门，省略时列出全部门",
        json_schema_extra={"enum": [*(item[0] for item in gate_ops.GATE_DEFINITIONS), None]},
    )
    severity: Literal["blocking", "advisory"] = Field(
        default="blocking", description="blocking 查阻塞，advisory 查建议和暂不能自动复核的答案",
    )
    offset: int = Field(default=0, ge=0)
    limit: int = Field(default=20, ge=1, le=100)

    @field_validator("gate")
    @classmethod
    def _check_gate(cls, value: str | None) -> str | None:
        if value is not None and value not in {item[0] for item in gate_ops.GATE_DEFINITIONS}:
            raise ValueError("请指定有效质量门或省略 gate 查询全部")
        return value


class GetCanvasDiagnosticsTool(PydanticTool[GetCanvasDiagnosticsInput]):
    name = "get_canvas_diagnostics"
    description = (
        "只读核对当前画布和澄清问题的质量门。返回全局计数和分页的问题代码、所属门、元素、"
        "字段及原因。若有阻塞，先看对应诊断，再按 ID 查询目标。"
    )
    input_model = GetCanvasDiagnosticsInput
    policy = tool_policy(
        "get_canvas_diagnostics",
        "leaf",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GetCanvasDiagnosticsInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        context = await _read_review_context(db, ctx)
        state = ExplorationState.model_validate(context.state)
        canvas = canvas_ops.normalize_canvas(state.canvas)
        readiness, _ = await exploration_service.question_ledger(db, context.id, canvas)
        issues = _canvas_issues(readiness, args.severity, args.gate)
        end = args.offset + args.limit
        payload = {
            "canvas_version": canvas["revision"],
            "ready": readiness["ready"],
            "blocking_count": readiness["blocking_count"],
            "advisory_count": readiness["advisory_count"],
            "total": len(issues),
            "next_offset": end if end < len(issues) else None,
            "items": issues[args.offset:end],
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


async def _canvas_change_receipt(
    db: AsyncSession,
    context: SessionContextRecord,
    original: dict[str, Any],
    candidate: dict[str, Any],
    kind: str,
    preview: bool,
) -> str:
    """预览和写入用同份账本比较门禁，预览版本不能当作下一次写入的依据。"""
    before = {item["id"]: item for item in original[kind]}
    after = {item["id"]: item for item in candidate[kind]}
    changed = [key for key in before.keys() & after.keys() if before[key] != after[key]]
    saved = not preview and before != after
    readiness, rows = await exploration_service.question_ledger(db, context.id, candidate)
    previous = gate_ops.evaluate_gates(original, rows)
    old_issues = _canvas_issues(previous, "blocking")
    current_issues = _canvas_issues(readiness, "blocking")
    old_keys = {canonical_json(issue) for issue in old_issues}
    new_keys = {canonical_json(issue) for issue in current_issues}
    introduced = [issue for issue in current_issues if canonical_json(issue) not in old_keys]
    if saved:
        candidate = await exploration_service.save_canvas(db, context, candidate)
    payload = {
        "preview": preview,
        "saved": saved,
        "canvas_version": candidate["revision"] if saved else original["revision"],
        "kind": kind,
        "created_ids": sorted(after.keys() - before.keys()),
        "updated_ids": sorted(changed),
        "removed_ids": sorted(before.keys() - after.keys()),
        "counts": canvas_ops.canvas_counts(candidate),
        "ready": readiness["ready"],
        "blocking_count": readiness["blocking_count"],
        "advisory_count": readiness["advisory_count"],
        "introduced_count": len(introduced),
        "resolved_count": len(old_keys - new_keys),
        "blocking_sample": (introduced or current_issues)[:5],
    }
    if preview:
        payload["guidance"] = "未写入，变更与质量门均为模拟结果。按原版本提交已确认的修改。"
    elif not saved:
        payload["guidance"] = "内容无变化，版本不变。请核对诊断，避免重复提交。"
    elif current_issues and not (old_keys - new_keys):
        payload["guidance"] = "原有阻塞未消除，请按 get_canvas_diagnostics 的定位复核。"
    return json.dumps(payload, ensure_ascii=False, default=str)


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
    preview: bool = Field(
        default=False, strict=True, description="传 true 只模拟变更和质量门结果，保留原画布与版本",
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
        "诊断或不确定的修改先传 preview=true，预览不写入。"
        "子项（属性 / 关系 / 步骤等）按 id、自然键合并，传 [] 清空，"
        '删除子项传 {"id":1,"_delete":true}。'
        "新增属性示例："
        '{"name":"customer_id","display_name":"客户编号","type_hint":"string","required":true}。'
        "enum 类型用 enum 数组声明至少两个选项，notes 填业务约束。key_attribute 引用字段的英文 name。"
        '对象关系示例：{"target":"material","name":"supplies","cardinality":"many-to-many"}。'
        "流程写明 goal、trigger 和 expected_outcome。"
        '步骤示例：{"seq":1,"name":"发起采购","actor":"buyer","description":"核对明细"}。'
        '流程和场景分支示例：{"from_step":1,"to_step":2,"condition":"审核通过"}，'
        "流程引用 seq，场景引用从 1 起的步骤位置，结束时 to_step 传 null。"
        '度量示例：{"name":"total","display_name":"总额","formula":"金额合计",'
        '"source_objects":["order"],"target":"不超过一万元"}。'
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
        context = await _read_review_context(db, ctx)
        if not args.preview:
            await db.refresh(context, with_for_update={"key_share": True})
        state = ExplorationState.model_validate(context.state or {})
        original = canvas_ops.normalize_canvas(state.canvas)
        merged = canvas_ops.merge_elements(
            original,
            args.kind,
            args.elements,
            expected_revision=args.expected_canvas_version,
        )
        return await _canvas_change_receipt(db, context, original, merged, args.kind, args.preview)


# ---------------------------------------------------------------------------
class RemoveElementsInput(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    kind: str = Field(description="画布类别")
    ids: list[int | str] = Field(min_length=1, description="要移除的元素 id 或 name")
    expected_canvas_version: int | None = Field(
        default=None, description="读取时的 canvas_version"
    )
    preview: bool = Field(
        default=False, strict=True, description="传 true 只模拟删除对质量门的影响，不改画布与版本",
    )


class RemoveElementsTool(PydanticTool[RemoveElementsInput]):
    name = "remove_elements"
    description = "按 id 或 name 移除画布元素。先传 preview=true 模拟删除，核对新增阻塞与引用。"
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
        context = await _read_review_context(db, ctx)
        if not args.preview:
            await db.refresh(context, with_for_update={"key_share": True})
        state = ExplorationState.model_validate(context.state or {})
        original = canvas_ops.normalize_canvas(state.canvas)
        canvas, _ = canvas_ops.remove_elements(
            original,
            args.kind,
            args.ids,
            expected_revision=args.expected_canvas_version,
        )
        return await _canvas_change_receipt(db, context, original, canvas, args.kind, args.preview)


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
        "gate_issue 表示尚未落实或需复核的答案。核对 ID 和选项后再处理指代。"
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
            "按画布类别 kind、元素 id 或 name、待落实字段 field 指明目标。"
            "kind 只能为 objects、actors、behaviors、rules、events、scenarios、processes。"
            "例如 objects 的 Order.amount 用 name=Order、field=amount，"
            "主键用 key_attribute，枚举用字段名.enum，规则用 rules 和 statement。"
        ),
    )
    options: list[str] = Field(default_factory=list, description="候选答案，前端可点选")
    suggestion: str = Field(default="", description="助手建议答案")

    @field_validator("target")
    @classmethod
    def _check_target(cls, value: dict[str, Any]) -> dict[str, Any]:
        validate_question_target(value)
        return value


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
        state = ExplorationState.model_validate(context.state)
        canvas = canvas_ops.normalize_canvas(state.canvas)
        items = []
        for record in records:
            question = {
                "id": str(record.id),
                "question": record.question,
                "target": record.target,
                "answer": record.answer,
            }
            issue = answered_question_issue(canvas, question)
            item = {
                "id": record.id,
                "status": record.status,
                "answer": record.answer,
                "review_issue": issue,
            }
            items.append(item)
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
        default="er", description="图种类：er 对象关系 / flow 流程或场景 / state 状态机 / sequence 时序"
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
        "质量门通过并确认文档版本后，根据需求和当前业务画布生成本体草稿，包含结构和执行配置。"
        "coverage 为实际编译覆盖情况。用 get_draft_detail 核对诊断、跳过项和警告。生成不会自动应用。"
    )
    input_model = GenerateDraftInput
    policy = tool_policy(
        "generate_draft",
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    def __init__(
        self,
        models: Callable[[], ModelResolver],
        commit_tool_batch: Callable[[AsyncSession], Awaitable[None]],
    ) -> None:
        self._models = models
        self._commit_tool_batch = commit_tool_batch

    async def run(self, args: GenerateDraftInput, ctx: ToolContext) -> str:
        if ctx.workspace_id is None:
            raise AgentException.message("生成草稿需要在工作区会话里使用")
        db = ctx.require_db()
        context, user_id = await _context(db, ctx, check_target=False)
        await AuthorizationService(db).require(ctx.workspace_id, user_id, Permission.ONTOLOGY_WRITE)
        item = await exploration_service.generate_draft(
            db,
            context,
            user_id,
            args.document_id,
            workspace_id=ctx.workspace_id,
            turn_id=ctx.turn_id,
            models=self._models(),
            before_inference=partial(self._commit_tool_batch, db),
        )
        payload = {
            "draft_id": item.id,
            "version": item.version,
            "document_id": item.document_id,
            "stale": item.stale,
            "created_count": item.created_count,
            "skipped_count": item.skipped_count,
            "warning_count": item.warning_count,
            "warnings": item.warnings[:5],
            "coverage": item.coverage,
            "diagnostic_count": len(item.diagnostics),
            "diagnostics": item.diagnostics[:5],
            "model_note_count": len(item.model_notes),
            "reused_count": len(item.reused_items),
            "conflict_count": item.conflict_count,
            "status": item.status,
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
class GetDraftDetailInput(BaseModel):
    draft_id: UUID = Field(description="生成草稿回执中的 draft_id")
    section: Literal[
        "created_items", "reused_items", "skipped_items", "warnings", "conflicts",
        "diagnostics", "model_notes",
    ] = Field(
        default="created_items", description="分页查看新增、复用、跳过、警告、冲突、编译诊断或模型备注",
    )
    offset: int = Field(default=0, ge=0, description="分页偏移")
    limit: int = Field(default=30, ge=1, le=100, description="每页条数")


class GetDraftDetailTool(PydanticTool[GetDraftDetailInput]):
    name = "get_draft_detail"
    description = (
        "分页审阅当前画布的草稿，核对状态、画布是否过期和各类计数。"
        "coverage 按实际编译统计，diagnostics 用于定位失败原因。model_notes 只有模型陈述，未经验证。"
        "reused_items 记录已有引用。只有 created_items 的 target_id 可用于选择，dependency_ids 是直接依赖，"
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
            elements = {item["id"]: item for group in draft.snapshot.values() for item in group}
            projected = []
            for candidate in items:
                element = elements.get(candidate["target_id"], {})
                projected.append({**candidate, "dependency_ids": dependency_ids(element)})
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
            "coverage": draft.coverage,
            "diagnostic_count": len(draft.diagnostics),
            "model_note_count": len(draft.model_notes),
            "reused_count": len(draft.reused_items),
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


def _mapping_service(ctx: ToolContext) -> ExplorationMappingService:
    if not ctx.is_context_lead or not ctx.user_id or not ctx.turn_id or not ctx.workspace_id:
        raise AgentException.message("映射工具仅供当前工作区探索对话的主 Agent 调用", status_code=403)
    return ExplorationMappingService(
        ctx.require_db(), ctx.workspace_id, ctx.user_id, ctx.session_id, ctx.turn_id,
    )


class SearchMappingSourcesInput(BaseModel, extra="forbid"):
    kind: Literal["pipeline", "dataset"]
    search: str = Field(default="", max_length=200, description="已保存的流水线名或数据集名，可模糊搜索")
    offset: int = Field(default=0, ge=0)
    limit: int = Field(default=15, ge=1, le=50)


class SearchMappingSourcesTool(PydanticTool[SearchMappingSourcesInput]):
    name = "search_mapping_sources"
    description = (
        "按名称查当前工作区已保存的流水线及成品输出，或数据资产湖中的数据集。"
        "从 items[].datasets[] 获取可用于连线的数据集 ID。不连接外部库。"
    )
    input_model = SearchMappingSourcesInput
    policy = tool_policy(
        name, "leaf", bindable_profiles=LEAD_ONLY, callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: SearchMappingSourcesInput, ctx: ToolContext) -> str:
        page = await _mapping_service(ctx).search(args.kind, args.search, args.offset, args.limit)
        return page.model_dump_json(exclude_none=True)


class GetMappingContextInput(BaseModel, extra="forbid"):
    dataset_ids: list[UUID] = Field(default_factory=list, max_length=50, description="要读取字段的数据集")
    target_ids: list[UUID] = Field(default_factory=list, max_length=100, description="限定对象或关系类型")
    offset: int = Field(default=0, ge=0)
    limit: int = Field(default=15, ge=1, le=50)
    include_preview: bool = Field(default=False, description="需要核实最近一次预览方案时开启")


class GetMappingContextTool(PydanticTool[GetMappingContextInput]):
    name = "get_mapping_context"
    description = (
        "读取会话绑定的编辑版本 revision、对象属性、主键、关系方向和已有映射，"
        "可带 dataset_ids 获取列、类型和可试跑版本，不读取数据行。按 next_offset 分页核对目标。"
    )
    input_model = GetMappingContextInput
    policy = tool_policy(
        name, "leaf", bindable_profiles=LEAD_ONLY, callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GetMappingContextInput, ctx: ToolContext) -> str:
        result = await _mapping_service(ctx).read(
            args.dataset_ids, args.target_ids, args.offset, args.limit,
            include_preview=args.include_preview,
        )
        return json.dumps(result, ensure_ascii=False, default=str)


class PreviewDataMappingsTool(PydanticTool[MappingPlan]):
    name = "preview_data_mappings"
    description = (
        "验证对象和关系连线，将最新预览保留在当前会话，不写入本体。base_revision 使用映射上下文的 revision。"
        "bindings 逐项填 property 和 column。单表关系填 edge_dataset_id，双表填 src_dataset_id、"
        "tgt_dataset_id，两种都需 src_key、tgt_key。返回变更前后对照及 preview_id。"
        "只传增量，保留其他连线。明确改接时才传 overwrite=true。"
    )
    input_model = MappingPlan
    policy = tool_policy(
        name, "mutation", bindable_profiles=LEAD_ONLY, callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: MappingPlan, ctx: ToolContext) -> str:
        result = await _mapping_service(ctx).preview(args)
        return json.dumps(result, ensure_ascii=False, default=str)


class ApplyDataMappingsInput(BaseModel, extra="forbid"):
    preview_id: UUID = Field(description="用户确认的当前会话最近一次有效预览 ID")
    confirm: StrictBool = Field(description="用户已确认具体映射变更时才传 true")


class ApplyDataMappingsTool(PydanticTool[ApplyDataMappingsInput]):
    name = "apply_data_mappings"
    description = (
        "将已预览的对象和关系映射一并写入绑定的编辑版本。须先向用户展示具体变动并获得确认。"
        "不发布、不试跑、不灌入。冲突时重新预览并确认。"
    )
    input_model = ApplyDataMappingsInput
    policy = tool_policy(
        name, "mutation", bindable_profiles=LEAD_ONLY, callable_profiles=CONTEXT_LEADS,
        requires_approval=True, replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: ApplyDataMappingsInput, ctx: ToolContext) -> str:
        if not args.confirm:
            raise AgentException.message("请先确认预览的映射变更")
        result = await _mapping_service(ctx).apply(args.preview_id)
        return json.dumps(result, ensure_ascii=False, default=str)


class RunMappingTrialInput(BaseModel, extra="forbid"):
    base_revision: str = Field(min_length=1, max_length=100, description="已核对的编辑版本 revision")
    confirm: StrictBool = Field(description="仅用户明确同意正式试跑且知晓通过即冻结时传 true")


class RunMappingTrialTool(PydanticTool[RunMappingTrialInput]):
    name = "run_mapping_trial"
    description = (
        "正式试跑整个已保存版本，返回对象、关系实例统计及告警。通过将冻结编辑版本，不发布或灌入。"
        "必须先说明冻结影响并取得独立确认，保存映射不代表已授权试跑。"
    )
    input_model = RunMappingTrialInput
    policy = tool_policy(
        name, "mutation", bindable_profiles=LEAD_ONLY, callable_profiles=CONTEXT_LEADS,
        requires_approval=True, replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: RunMappingTrialInput, ctx: ToolContext) -> str:
        if not args.confirm or not ctx.workspace_id:
            raise AgentException.message("请先确认正式试跑，试跑通过会冻结当前编辑版本")
        db = ctx.require_db()
        context, user_id = await _context(db, ctx, check_target=False)
        result = await run_mapping_trial(db, context, user_id, ctx.workspace_id, args.base_revision)
        return json.dumps(result, ensure_ascii=False, default=str)


def register_exploration_tools(
    models: Callable[[], ModelResolver],
    commit_tool_batch: Callable[[AsyncSession], Awaitable[None]],
) -> None:
    """组装根提供工作区模型解析器，探索工具仅在澄清上下文激活时可见。"""
    tools = (
        GetCanvasElementsTool(),
        GetCanvasDiagnosticsTool(),
        GetExplorationQuestionsTool(),
        GetDraftDetailTool(),
        UpsertElementsTool(),
        RemoveElementsTool(),
        RaiseQuestionsTool(),
        ResolveQuestionsTool(),
        GenerateDocumentTool(),
        ShowDiagramTool(),
        GenerateDraftTool(models, commit_tool_batch),
        ApplyDraftTool(),
        SearchMappingSourcesTool(),
        GetMappingContextTool(),
        PreviewDataMappingsTool(),
        ApplyDataMappingsTool(),
        RunMappingTrialTool(),
    )
    register_context_tools(EXPLORATION_KIND, tools)
