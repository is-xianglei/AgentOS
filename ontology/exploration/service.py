"""业务澄清领域服务：上下文创建 / 切换、画布读写、澄清账本。

画布只经工具写；REST 只读。所有写入落在绑定的编辑中草稿的 session_contexts.state，
应用阶段才经现有语义层写进版本。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, TypeIs
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import desc, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.prompts.exploration import (
    EXPLORATION_LIMITS,
    render_exploration,
    render_exploration_material,
)
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.exploration import EXPLORATION_KIND, EXPLORATION_TOOLS, TARGET_KIND, converter
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import gates as gate_ops
from ontology.exploration.models import (
    QUESTION_KINDS,
    OntologyExplorationDocumentRecord,
    OntologyExplorationDraftRecord,
    OntologyExplorationQuestionRecord,
    QuestionKind,
)
from ontology.exploration.schemas import (
    CanvasResponse,
    ContextItem,
    ExplorationDocumentItem,
    ExplorationDocumentSummary,
    ExplorationDraftItem,
    ExplorationDraftSummary,
    ExplorationSessionDetail,
    ExplorationSessionItem,
    ExplorationState,
    GateSummary,
    QuestionItem,
)
from ontology.gates import structure_issues
from ontology.models import OntologyVersionRecord
from ontology.service import OntologyService, iso
from ontology.snapshot import canonical_json, sha256_text
from session.contexts import CollaborationSource, ContextKind, active_context, register_context_kind
from session.models import SessionContextRecord, SessionRecord
from session.service import SessionContextView, SessionService


def _state(context: SessionContextRecord | SessionContextView) -> ExplorationState:
    try:
        return ExplorationState.model_validate(context.state or {})
    except ValidationError as exc:
        raise ontology_error(
            "exploration_canvas_invalid",
            "会话上下文状态已损坏，无法读取画布",
            {"context_id": context.id, "errors": exc.errors()[:3]},
        )


def _require_editable(version: OntologyVersionRecord) -> None:
    if version.node_kind != "draft" or version.lifecycle_status != "editing":
        raise ontology_error(
            "exploration_target_not_editable",
            "只有编辑中的草稿可以做业务澄清",
            {"version_id": version.id, "lifecycle_status": version.lifecycle_status},
        )


def _question_item(record: OntologyExplorationQuestionRecord) -> QuestionItem:
    return QuestionItem(
        id=record.id,
        kind=record.kind,
        question=record.question,
        target=dict(record.target or {}),
        options=[str(item) for item in record.options or []],
        suggestion=record.suggestion,
        status=record.status,
        answer=record.answer,
        created_at=record.created_at,
        resolved_at=record.resolved_at,
    )


def _context_item(context: SessionContextRecord) -> ContextItem:
    return ContextItem(
        id=context.id,
        kind=context.kind,
        target_kind=context.target_kind,
        target_id=context.target_id,
        status=context.status,
        revision=context.revision,
        state_version=context.state_version,
    )


async def _open_counts(db: AsyncSession, context_id: UUID) -> dict[str, int]:
    rows = (await db.execute(
        select(
            OntologyExplorationQuestionRecord.kind,
            func.count(),
        )
        .where(
            OntologyExplorationQuestionRecord.context_id == context_id,
            OntologyExplorationQuestionRecord.status == "open",
            OntologyExplorationQuestionRecord.is_deleted.is_(False),
        )
        .group_by(OntologyExplorationQuestionRecord.kind)
    )).all()
    counts = {"blocking": 0, "advisory": 0}
    for kind, count in rows:
        counts[str(kind)] = int(count)
    return counts


async def _blocking_open(db: AsyncSession, context_id: UUID) -> int:
    return (await _open_counts(db, context_id))["blocking"]


async def _sync_question_counts(db: AsyncSession, context: SessionContextRecord) -> None:
    """把未决问题数量写回工作台状态，模型快照和质量门另查真实账本。"""
    counts = await _open_counts(db, context.id)
    state = _state(context)
    state.open_blocking = counts["blocking"]
    state.open_advisory = counts["advisory"]
    context.state = state.model_dump(mode="json")


async def _questions(db: AsyncSession, context_id: UUID) -> list[OntologyExplorationQuestionRecord]:
    stmt = (
        select(OntologyExplorationQuestionRecord)
        .where(
            OntologyExplorationQuestionRecord.context_id == context_id,
            OntologyExplorationQuestionRecord.is_deleted.is_(False),
        )
        .order_by(
            OntologyExplorationQuestionRecord.status.desc(),
            OntologyExplorationQuestionRecord.id,
        )
    )
    return list(await db.scalars(stmt))


async def _latest_context(db: AsyncSession, session_id: UUID) -> SessionContextRecord | None:
    current = await active_context(db, session_id)
    if current is not None:
        return current
    stmt = (
        select(SessionContextRecord)
        .where(
            SessionContextRecord.session_id == session_id,
            SessionContextRecord.kind == EXPLORATION_KIND,
            SessionContextRecord.is_deleted.is_(False),
        )
        .order_by(desc(SessionContextRecord.updated_at), desc(SessionContextRecord.id))
    )
    return (await db.scalars(stmt)).first()


def _initial_canvas(version: OntologyVersionRecord) -> dict[str, Any]:
    semantic = version.semantic or {}
    raw = semantic.get("canvas") if isinstance(semantic, Mapping) else None
    if isinstance(raw, Mapping) and any(raw.get(kind) for kind in canvas_ops.CANVAS_KINDS):
        return canvas_ops.normalize_canvas(raw)
    return canvas_ops.canvas_from_snapshot(version.snapshot)


async def create_session(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    draft_version_id: UUID,
    title: str | None = None,
) -> ExplorationSessionDetail:
    """新建探索会话：复用 sessions，额外写一条 active 上下文并初始化画布。"""
    service = OntologyService(db)
    ontology = await service.get_ontology(workspace_id, ontology_id)
    version = await service.get_version(ontology, draft_version_id)
    _require_editable(version)

    canvas = _initial_canvas(version)
    state = ExplorationState(
        ontology_id=ontology.id,
        ontology_name=ontology.name,
        version_id=version.id,
        version_number=version.version_number,
        canvas=canvas,
        canvas_version=int(canvas.get("revision") or 0),
    )
    metadata = {"exploration": {"ontology_id": str(ontology.id), "version_id": str(version.id)}}
    session = await SessionService(db).create(
        title=title or f"{ontology.name} · {version.version_number} 业务澄清",
        model_name=None,
        system_prompt=None,
        metadata=metadata,
        user_id=user_id,
        workspace_id=workspace_id,
    )
    context = SessionContextRecord(
        session_id=session.id,
        kind=EXPLORATION_KIND,
        target_kind=TARGET_KIND,
        target_id=version.id,
        state=state.model_dump(mode="json"),
        state_version=1,
        revision=state.canvas_version,
        status="active",
        created_by=user_id,
    )
    db.add(context)
    await db.flush()
    return await session_detail(db, workspace_id, user_id, ontology_id, session.id)


async def list_sessions(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    draft_version_id: UUID | None = None,
) -> list[ExplorationSessionItem]:
    service = OntologyService(db)
    ontology = await service.get_ontology(workspace_id, ontology_id)
    versions = await service.repo.list_versions_light(ontology.id)
    version_numbers = {item.id: item.version_number for item in versions}
    if draft_version_id is not None:
        if draft_version_id not in version_numbers:
            raise ontology_error(
                "version_not_found", details={"version_id": draft_version_id}
            )
        target_ids = [draft_version_id]
    else:
        target_ids = [item.id for item in versions]
    if not target_ids:
        return []

    stmt = (
        select(SessionContextRecord)
        .where(
            SessionContextRecord.kind == EXPLORATION_KIND,
            SessionContextRecord.target_kind == TARGET_KIND,
            SessionContextRecord.target_id.in_(target_ids),
            SessionContextRecord.is_deleted.is_(False),
        )
        .order_by(desc(SessionContextRecord.updated_at), desc(SessionContextRecord.id))
    )
    session_service = SessionService(db)
    items: list[ExplorationSessionItem] = []
    for context in await db.scalars(stmt):
        session = await db.get(SessionRecord, context.session_id)
        if session is None or session.is_deleted:
            continue
        if not await session_service.check_access(session, user_id, workspace_id):
            continue
        state = _state(context)
        canvas = canvas_ops.normalize_canvas(state.canvas)
        items.append(
            ExplorationSessionItem(
                session_id=session.id,
                title=session.title,
                context_id=context.id,
                status=context.status,
                version_id=state.version_id,
                version_number=version_numbers.get(state.version_id) or state.version_number,
                canvas_version=int(canvas["revision"]),
                counts=canvas_ops.canvas_counts(canvas),
                blocking_open=await _blocking_open(db, context.id),
                updated_at=context.updated_at,
            )
        )
    return items


async def session_detail(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
) -> ExplorationSessionDetail:
    session_service = SessionService(db)
    session = await session_service.require_read_access(session_id, user_id, workspace_id)
    context = await _latest_context(db, session_id)
    if context is None:
        raise ontology_error(
            "exploration_context_not_found", details={"session_id": session_id}
        )
    if context.kind != EXPLORATION_KIND or context.target_kind != TARGET_KIND:
        raise ontology_error(
            "exploration_context_not_found",
            "该会话的当前上下文不是业务澄清",
            {"session_id": session_id, "context_id": context.id},
        )
    # 路径里的 ontology 与上下文记录必须一致，避免借别的本体路径读画布。
    state = _state(context)
    if state.ontology_id != ontology_id:
        raise ontology_error(
            "exploration_context_not_found",
            "该会话不属于这个本体",
            {"session_id": session_id, "context_id": context.id},
        )
    canvas = canvas_ops.normalize_canvas(state.canvas)
    records = await _questions(db, context.id)
    questions = [_question_item(item) for item in records]
    readiness = gate_ops.evaluate_gates(canvas, _gate_question_rows(records))
    # 共享读取、已归档会话和已发布版本仍可查看历史画布。
    editable = False
    if session.user_id == user_id and session.lifecycle != "archived" and context.status == "active":
        try:
            await _resolve_target(db, context, user_id, workspace_id)
        except AgentException as exc:
            if exc.error_code not in {
                "ontology_not_found", "version_not_found", "exploration_target_not_editable",
            }:
                raise
        else:
            editable = True
    return ExplorationSessionDetail(
        session_id=session.id,
        title=session.title,
        session_status=await session_service.status_of(session),
        editable=editable,
        ontology_id=state.ontology_id,
        ontology_name=state.ontology_name,
        version_number=state.version_number,
        context=_context_item(context),
        canvas=canvas,
        counts=canvas_ops.canvas_counts(canvas),
        blocking_open=await _blocking_open(db, context.id),
        readiness=GateSummary.model_validate(readiness),
        questions=questions,
    )


async def canvas_response(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
) -> CanvasResponse:
    detail = await session_detail(db, workspace_id, user_id, ontology_id, session_id)
    return CanvasResponse(
        context_id=detail.context.id,
        canvas=detail.canvas,
        canvas_version=int(detail.canvas.get("revision") or 0),
        counts=detail.counts,
        blocking_open=detail.blocking_open,
        readiness=detail.readiness,
        editable=detail.editable,
    )


async def activate_context(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
    context_id: UUID,
) -> ExplorationSessionDetail:
    """切换会话的 active 上下文；旧的挂起保留画布与未决问题。"""

    async def validate_target(context: SessionContextRecord) -> None:
        if (
            context.kind != EXPLORATION_KIND
            or context.target_kind != TARGET_KIND
            or _state(context).ontology_id != ontology_id
        ):
            raise ontology_error(
                "exploration_context_not_found",
                "该上下文不属于这个本体",
                {"context_id": context_id},
            )
        await require_kind().resolve_target(db, context, user_id, workspace_id)

    activated = await SessionService(db).activate_context(
        session_id, user_id, workspace_id, context_id, validate_target=validate_target
    )
    if not activated:
        raise ontology_error(
            "exploration_context_not_found", details={"context_id": context_id}
        )
    return await session_detail(db, workspace_id, user_id, ontology_id, session_id)


async def resolve_question(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
    question_id: UUID,
    answer: str,
) -> QuestionItem:
    context = await _writable_exploration_context(
        db, workspace_id, user_id, ontology_id, session_id
    )
    await db.refresh(context, with_for_update={"key_share": True})
    await _resolve_target(db, context, user_id, workspace_id)
    record = (await db.scalars(
        select(OntologyExplorationQuestionRecord).where(
            OntologyExplorationQuestionRecord.id == question_id,
            OntologyExplorationQuestionRecord.context_id == context.id,
            OntologyExplorationQuestionRecord.is_deleted.is_(False),
        )
    )).first()
    if record is None:
        raise ontology_error(
            "exploration_question_not_found", details={"question_id": question_id}
        )
    if record.status != "open":
        raise ontology_error(
            "exploration_question_not_open", details={"question_id": question_id}
        )
    text = answer.strip()
    if not text:
        raise ontology_error("validation_failed", "答案不能为空")
    record.status = "resolved"
    record.answer = text
    record.resolved_by = user_id
    record.resolved_at = datetime.now(UTC)
    await db.flush()
    await _sync_question_counts(db, context)
    await db.flush()
    return _question_item(record)


# ------------------------------------------------------------------ 工具侧写入


def _normalized(text: str) -> str:
    return " ".join(text.split()).strip()


def _is_question_kind(value: str) -> TypeIs[QuestionKind]:
    """按账本约束收窄工具提交的问题级别。"""
    return value in QUESTION_KINDS


async def raise_questions(
    db: AsyncSession, context: SessionContextRecord, questions: Sequence[Mapping[str, Any]]
) -> list[OntologyExplorationQuestionRecord]:
    """登记澄清账本；同题按归一化文本 + 目标去重，已销账的重新打开。"""
    await db.refresh(context, with_for_update={"key_share": True})
    records: list[OntologyExplorationQuestionRecord] = []
    for item in questions:
        question = _normalized(str(item.get("question") or ""))
        if not question:
            raise ontology_error("validation_failed", "问题的 question 不能为空")
        kind = str(item.get("kind") or "advisory")
        if not _is_question_kind(kind):
            raise ontology_error(
                "validation_failed", f"问题级别必须是 {' / '.join(QUESTION_KINDS)}"
            )
        target = dict(item.get("target") or {})
        options = [str(option) for option in item.get("options") or []]
        suggestion = str(item.get("suggestion") or "")
        fingerprint = snap.sha256_text(
            snap.canonical_json({"question": question, "kind": kind, "target": target})
        )
        record = (await db.scalars(
            select(OntologyExplorationQuestionRecord).where(
                OntologyExplorationQuestionRecord.context_id == context.id,
                OntologyExplorationQuestionRecord.fingerprint == fingerprint,
            )
        )).first()
        if record is None:
            record = OntologyExplorationQuestionRecord(
                context_id=context.id,
                kind=kind,
                question=question,
                fingerprint=fingerprint,
                target=target,
                options=options,
                suggestion=suggestion,
                status="open",
            )
            db.add(record)
        else:
            record.kind = kind
            record.question = question
            record.target = target
            if options:
                record.options = options
            if suggestion:
                record.suggestion = suggestion
            if record.status != "open":
                record.status = "open"
                record.answer = None
                record.resolved_by = None
                record.resolved_at = None
        await db.flush()
        records.append(record)
    await _sync_question_counts(db, context)
    await db.flush()
    return records


async def resolve_questions(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    answers: Sequence[Mapping[str, Any]],
) -> list[OntologyExplorationQuestionRecord]:
    await db.refresh(context, with_for_update={"key_share": True})
    records: list[OntologyExplorationQuestionRecord] = []
    for item in answers:
        raw_id = item.get("id")
        try:
            question_id = UUID(str(raw_id))
        except ValueError as exc:
            raise ontology_error("validation_failed", "销账需要有效的问题 ID") from exc
        answer = str(item.get("answer") or "").strip()
        if not answer:
            raise ontology_error("validation_failed", "销账需要非空 answer")
        record = (await db.scalars(
            select(OntologyExplorationQuestionRecord).where(
                OntologyExplorationQuestionRecord.id == question_id,
                OntologyExplorationQuestionRecord.context_id == context.id,
                OntologyExplorationQuestionRecord.is_deleted.is_(False),
            )
        )).first()
        if record is None:
            raise ontology_error(
                "exploration_question_not_found", details={"question_id": question_id}
            )
        if record.status != "open":
            raise ontology_error(
                "exploration_question_not_open", details={"question_id": question_id}
            )
        record.status = "resolved"
        record.answer = answer
        record.resolved_by = user_id
        record.resolved_at = datetime.now(UTC)
        await db.flush()
        records.append(record)
    await _sync_question_counts(db, context)
    await db.flush()
    return records


async def save_canvas(
    db: AsyncSession, context: SessionContextRecord, canvas: Mapping[str, Any]
) -> dict[str, Any]:
    """把工具算好的新画布写回 state；revision 同时镜像到会话上下文列。"""
    normalized = canvas_ops.normalize_canvas(canvas)
    state = _state(context)
    state.canvas = normalized
    state.canvas_version = int(normalized["revision"])
    context.state = state.model_dump(mode="json")
    context.revision = state.canvas_version
    await db.flush()
    return normalized


# ------------------------------------------------------------------ 需求文档


def _cell(value: Any) -> str:
    text = " ".join(str(value or "").split())
    return text.replace("|", "\\|") or "—"


def _display(item: Mapping[str, Any]) -> str:
    return str(item.get("display_name") or item.get("name") or "").strip()


def _field_table(fields: Sequence[Mapping[str, Any]]) -> list[str]:
    lines = [
        "",
        "| 显示名 | 技术名 | 类型 | 必填 | 枚举 | 业务约束 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for field in fields:
        values = "、".join(field["enum"])
        required = "是" if field["required"] else "否"
        cells = (
            field["display_name"], field["name"], field["type_hint"], required, values,
            field["notes"],
        )
        lines.append("| " + " | ".join(_cell(value) for value in cells) + " |")
    lines.append("")
    return lines


def _render_document(
    state: ExplorationState,
    canvas: Mapping[str, Any],
    questions: Sequence[OntologyExplorationQuestionRecord],
    readiness: Mapping[str, Any],
    *,
    title: str,
    forced: bool,
) -> str:
    """确定性渲染：同一份画布与账本永远得到同一份 Markdown，不调用模型。"""
    data = canvas_ops.normalize_canvas(canvas)
    objects = data["objects"]
    actors = data["actors"]
    behaviors = data["behaviors"]
    events = data["events"]
    rules = data["rules"]
    scenarios = data["scenarios"]
    processes = data["processes"]

    lines: list[str] = [
        f"# {title}",
        "",
        f"- 本体：{state.ontology_name}",
        f"- 版本：{state.version_number}",
        f"- 画布：v{data['revision']}",
        f"- 生成时间：{iso(datetime.now(UTC))}",
    ]
    if forced:
        lines.append("- **强制生成**：质量门未全部通过，内容含兜底项，请逐条复核。")
    else:
        lines.append("- 质量门：全部通过。")

    lines += ["", "## 1. 业务范围", ""]
    if scenarios:
        for scenario in scenarios:
            lines.append(f"- **{_display(scenario)}**：{_cell(scenario.get('goal'))}")
            if scenario.get("process_ref"):
                lines.append(f"  - 关联流程：{scenario['process_ref']}")
    else:
        lines.append("（未填写业务场景）")

    lines += ["", "## 2. 对象模型", ""]
    if not objects:
        lines.append("（未定义对象）")
    for obj in objects:
        lines += ["", f"### {_display(obj)}（{obj['name']}）", ""]
        if obj.get("description"):
            lines.append(str(obj["description"]))
            lines.append("")
        if obj.get("key_attribute"):
            lines.append(f"业务主键：`{obj['key_attribute']}`")
            lines.append("")
        attributes = obj["attributes"]
        if attributes:
            lines.extend(_field_table(attributes))
        else:
            lines.append("（未定义属性）")
        relations = obj.get("relations") or []
        if relations:
            lines += ["", "关系："]
            for relation in relations:
                label = relation.get("display_name") or relation.get("name") or relation.get("target")
                lines.append(
                    f"- {label} → {relation.get('target')}（{relation.get('cardinality') or '未定基数'}）"
                )

    lines += ["", "## 3. 业务主体", ""]
    if not actors:
        lines.append("（未定义业务主体）")
    for actor in actors:
        duties = "、".join(str(item) for item in actor.get("responsibilities") or [])
        suffix = f"：{duties}" if duties else ""
        lines.append(f"- **{_display(actor)}**（{actor.get('kind')}）{suffix}")
        if actor["attributes"]:
            lines.extend(_field_table(actor["attributes"]))

    lines += ["", "## 4. 业务行为", ""]
    if not behaviors:
        lines.append("（未定义业务行为）")
    for behavior in behaviors:
        lines.append(f"- **{_display(behavior)}**")
        if behavior.get("description"):
            lines.append(f"  - 说明：{behavior['description']}")
        lines.append(f"  - 主体：{behavior.get('actor') or '—'}；对象：{behavior.get('object') or '—'}")
        if behavior.get("trigger"):
            lines.append(f"  - 触发：{behavior['trigger']}")
        if behavior.get("outcome"):
            lines.append(f"  - 结果：{behavior['outcome']}")
        if behavior.get("from_state") or behavior.get("to_state"):
            lines.append(
                f"  - 状态迁移：{behavior.get('from_state') or '—'} → {behavior.get('to_state') or '—'}"
            )
        if behavior.get("constraints"):
            lines.append(f"  - 约束：{'、'.join(str(item) for item in behavior['constraints'])}")
        if behavior.get("needs_approval"):
            lines.append("  - 需要审批")
        if behavior["inputs"]:
            lines.append("  - 输入")
            lines.extend(_field_table(behavior["inputs"]))

    lines += ["", "## 5. 业务规则", ""]
    if not rules:
        lines.append("（未定义业务规则）")
    for rule in rules:
        applies = f"；作用于 {rule['applies_to']}" if rule.get("applies_to") else ""
        lines.append(f"- **{_display(rule)}**（{rule.get('kind')}）：{_cell(rule.get('statement'))}{applies}")
        if rule.get("error_message"):
            lines.append(f"  - 错误提示：{rule['error_message']}")

    lines += ["", "## 6. 业务事件", ""]
    if not events:
        lines.append("（未定义业务事件）")
    for event in events:
        lines.append(f"- **{_display(event)}**：来源 {event.get('source') or '—'}")
        if event.get("payload"):
            lines.append(f"  - 载荷：{'、'.join(str(item) for item in event['payload'])}")
        if event.get("consequences"):
            lines.append(f"  - 后续：{'、'.join(str(item) for item in event['consequences'])}")

    lines += ["", "## 7. 流程与度量", ""]
    if not processes:
        lines.append("（未定义业务流程）")
    for process in processes:
        lines += ["", f"### {_display(process)}", ""]
        steps = process.get("steps") or []
        if steps:
            lines.append("| 序号 | 步骤 | 主体 | 行为 | 输入 | 输出 |")
            lines.append("| --- | --- | --- | --- | --- | --- |")
            for step in steps:
                lines.append(
                    f"| {_cell(step.get('seq'))} | {_cell(step.get('name'))} "
                    f"| {_cell(step.get('actor'))} | {_cell(step.get('behavior'))} "
                    f"| {_cell('、'.join(str(item) for item in step.get('inputs') or []))} "
                    f"| {_cell('、'.join(str(item) for item in step.get('outputs') or []))} |"
                )
        else:
            lines.append("（未定义流程步骤）")
        branches = process.get("branches") or []
        if branches:
            lines += ["", "分支："]
            for branch in branches:
                lines.append(
                    f"- {branch.get('from_step')} → {branch.get('to_step')}"
                    f"（{branch.get('condition') or branch.get('kind') or '无条件'}）"
                )
        metrics = process.get("metrics") or []
        if metrics:
            lines += ["", "度量："]
            for metric in metrics:
                lines.append(f"- **{_display(metric)}**：{_cell(metric.get('formula'))}")

    lines += ["", "## 8. 场景与验收", ""]
    if not scenarios:
        lines.append("（未定义业务场景）")
    for scenario in scenarios:
        lines += ["", f"### {_display(scenario)}", ""]
        lines.append(f"- 目标：{scenario.get('goal') or '—'}")
        if scenario.get("steps"):
            lines.append("- 步骤：")
            for index, step in enumerate(scenario["steps"], start=1):
                lines.append(f"  {index}. {step}")
        if scenario.get("branches"):
            lines.append(f"- 分支：{'、'.join(str(item) for item in scenario['branches'])}")
        if scenario.get("expected_outcome"):
            lines.append(f"- 预期结果：{scenario['expected_outcome']}")

    lines += ["", "## 9. 澄清记录", ""]
    if not questions:
        lines.append("（没有澄清问题）")
    else:
        lines.append("| 级别 | 问题 | 状态 | 答案 |")
        lines.append("| --- | --- | --- | --- |")
        for question in questions:
            lines.append(
                f"| {_cell(question.kind)} | {_cell(question.question)} "
                f"| {_cell(question.status)} | {_cell(question.answer)} |"
            )

    failed = [gate for gate in readiness.get("gates") or [] if gate.get("blocking")]
    if forced and failed:
        lines += ["", "## 10. 未通过的质量门", ""]
        for gate in failed:
            lines.append(f"### {gate['label']}")
            for issue in gate["blocking"]:
                lines.append(f"- {issue['message']}")

    lines += ["", "---", "", "本文件由业务画布确定性渲染；画布变更后需重新生成。"]
    return "\n".join(lines)


def _is_stale(record: OntologyExplorationDocumentRecord, canvas: Mapping[str, Any]) -> bool:
    return record.canvas_fingerprint != canvas_ops.canvas_fingerprint(canvas)


def _document_summary(
    record: OntologyExplorationDocumentRecord, stale: bool
) -> ExplorationDocumentSummary:
    return ExplorationDocumentSummary(
        id=record.id,
        context_id=record.context_id,
        version=record.version,
        title=record.title,
        status=record.status,
        forced=record.forced,
        stale=stale,
        created_at=record.created_at,
    )


def _document_item(
    record: OntologyExplorationDocumentRecord, stale: bool
) -> ExplorationDocumentItem:
    return ExplorationDocumentItem(
        **_document_summary(record, stale).model_dump(),
        markdown=record.markdown,
        canvas_fingerprint=record.canvas_fingerprint,
        failed_gates=[dict(item) for item in record.failed_gates or []],
    )


def _gate_question_rows(
    records: Sequence[OntologyExplorationQuestionRecord],
) -> list[dict[str, Any]]:
    """门禁同时核对未决问题和已回答的业务约束，不依赖未决计数。"""
    return [
        {
            "id": str(record.id),
            "kind": record.kind,
            "question": record.question,
            "status": record.status,
            "target": record.target,
            "answer": record.answer,
        }
        for record in records
    ]


async def generate_document(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    title: str | None = None,
    force: bool = False,
) -> ExplorationDocumentItem:
    """门禁通过才生成；force 时记录未过的门。旧 current 一律转 superseded。"""
    await db.refresh(context, with_for_update={"key_share": True})
    state = _state(context)
    canvas = canvas_ops.normalize_canvas(state.canvas)
    records = await _questions(db, context.id)
    readiness = gate_ops.evaluate_gates(canvas, _gate_question_rows(records))
    if not readiness["ready"] and not force:
        failed = [
            {
                "key": gate["key"],
                "label": gate["label"],
                "blocking": gate["blocking"],
            }
            for gate in readiness["gates"]
            if gate["blocking"]
        ]
        raise ontology_error(
            "exploration_gates_blocked",
            "质量门还有阻塞项，不能生成需求文档",
            {
                "blocking_count": readiness["blocking_count"],
                "current_gate": readiness["current_gate"],
                "gates": failed,
            },
        )

    document_title = (title or "").strip() or f"{state.ontology_name} · {state.version_number} 需求文档"
    failed_gates = [
        {
            "key": gate["key"],
            "label": gate["label"],
            "blocking": gate["blocking"],
        }
        for gate in readiness["gates"]
        if gate["blocking"]
    ]
    version = int(
        await db.scalar(
            select(func.max(OntologyExplorationDocumentRecord.version)).where(
                OntologyExplorationDocumentRecord.context_id == context.id
            )
        )
        or 0
    ) + 1
    await db.execute(
        update(OntologyExplorationDocumentRecord)
        .where(
            OntologyExplorationDocumentRecord.context_id == context.id,
            OntologyExplorationDocumentRecord.status == "current",
        )
        .values(status="superseded")
    )
    record = OntologyExplorationDocumentRecord(
        context_id=context.id,
        version=version,
        title=document_title,
        markdown=_render_document(
            state,
            canvas,
            records,
            readiness,
            title=document_title,
            forced=not readiness["ready"],
        ),
        canvas_fingerprint=canvas_ops.canvas_fingerprint(canvas),
        status="current",
        forced=not readiness["ready"],
        failed_gates=failed_gates,
        created_by=user_id,
    )
    db.add(record)
    await db.flush()
    return _document_item(record, False)


async def list_documents(db: AsyncSession, context: SessionContextRecord) -> list[ExplorationDocumentSummary]:
    state = _state(context)
    canvas = canvas_ops.normalize_canvas(state.canvas)
    stmt = (
        select(OntologyExplorationDocumentRecord)
        .where(
            OntologyExplorationDocumentRecord.context_id == context.id,
            OntologyExplorationDocumentRecord.is_deleted.is_(False),
        )
        .order_by(desc(OntologyExplorationDocumentRecord.version))
    )
    return [_document_summary(record, _is_stale(record, canvas)) for record in await db.scalars(stmt)]


async def document_detail(
    db: AsyncSession, context: SessionContextRecord, document_id: UUID
) -> ExplorationDocumentItem:
    record = (await db.scalars(
        select(OntologyExplorationDocumentRecord).where(
            OntologyExplorationDocumentRecord.id == document_id,
            OntologyExplorationDocumentRecord.context_id == context.id,
            OntologyExplorationDocumentRecord.is_deleted.is_(False),
        )
    )).first()
    if record is None:
        raise ontology_error(
            "exploration_document_not_found", details={"document_id": document_id}
        )
    state = _state(context)
    return _document_item(record, _is_stale(record, state.canvas))


async def _document_context(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, ontology_id: UUID, session_id: UUID
) -> SessionContextRecord:
    await SessionService(db).require_read_access(session_id, user_id, workspace_id)
    return await _session_exploration_context(db, ontology_id, session_id)


async def _session_exploration_context(
    db: AsyncSession, ontology_id: UUID, session_id: UUID, *, active_only: bool = False
) -> SessionContextRecord:
    context = (
        await active_context(db, session_id) if active_only else await _latest_context(db, session_id)
    )
    if context is None or context.kind != EXPLORATION_KIND or context.target_kind != TARGET_KIND:
        raise ontology_error(
            "exploration_context_not_found", details={"session_id": session_id}
        )
    if _state(context).ontology_id != ontology_id:
        raise ontology_error(
            "exploration_context_not_found",
            "该会话不属于这个本体",
            {"session_id": session_id, "context_id": context.id},
        )
    return context


async def _writable_exploration_context(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, ontology_id: UUID, session_id: UUID
) -> SessionContextRecord:
    session = await SessionService(db).require_write_access(session_id, user_id, workspace_id)
    if session.lifecycle == "archived":
        raise AgentException.message("会话已归档", status_code=409, error_code="session_archived")
    return await _session_exploration_context(db, ontology_id, session_id, active_only=True)


async def generate_session_document(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
    title: str | None = None,
    force: bool = False,
) -> ExplorationDocumentItem:
    context = await _writable_exploration_context(
        db, workspace_id, user_id, ontology_id, session_id
    )
    await _resolve_target(db, context, user_id, workspace_id)
    return await generate_document(db, context, user_id, title, force)


async def session_documents(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
) -> list[ExplorationDocumentSummary]:
    context = await _document_context(db, workspace_id, user_id, ontology_id, session_id)
    return await list_documents(db, context)


async def session_document(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
    document_id: UUID,
) -> ExplorationDocumentItem:
    context = await _document_context(db, workspace_id, user_id, ontology_id, session_id)
    return await document_detail(db, context, document_id)


# ------------------------------------------------------------------ 草稿生成与应用


def _draft_summary(
    record: OntologyExplorationDraftRecord, stale: bool
) -> ExplorationDraftSummary:
    return ExplorationDraftSummary(
        id=record.id,
        context_id=record.context_id,
        version=record.version,
        document_id=record.document_id,
        status=record.status,
        canvas_fingerprint=record.canvas_fingerprint,
        created_count=len(record.created_items or []),
        skipped_count=len(record.skipped_items or []),
        warning_count=len(record.warnings or []),
        conflict_count=len(record.conflicts or []),
        target_version_id=record.target_version_id,
        stale=stale,
        created_at=record.created_at,
    )


def _draft_item(
    record: OntologyExplorationDraftRecord, stale: bool
) -> ExplorationDraftItem:
    return ExplorationDraftItem(
        **_draft_summary(record, stale).model_dump(),
        snapshot=snap.normalize_snapshot(record.snapshot),
        created_items=[dict(item) for item in record.created_items or []],
        skipped_items=[dict(item) for item in record.skipped_items or []],
        warnings=[str(item) for item in record.warnings or []],
        conflicts=[dict(item) for item in record.conflicts or []],
    )


def _draft_stale(
    record: OntologyExplorationDraftRecord, canvas: Mapping[str, Any]
) -> bool:
    return record.canvas_fingerprint != canvas_ops.canvas_fingerprint(canvas)


async def _require_current_document(
    db: AsyncSession, context_id: UUID, document_id: UUID | None
) -> OntologyExplorationDocumentRecord:
    if document_id is not None:
        record = (await db.scalars(
            select(OntologyExplorationDocumentRecord).where(
                OntologyExplorationDocumentRecord.id == document_id,
                OntologyExplorationDocumentRecord.context_id == context_id,
                OntologyExplorationDocumentRecord.is_deleted.is_(False),
            )
        )).first()
        if record is None:
            raise ontology_error(
                "exploration_document_not_found", details={"document_id": document_id}
            )
        return record
    record = (await db.scalars(
        select(OntologyExplorationDocumentRecord)
        .where(
            OntologyExplorationDocumentRecord.context_id == context_id,
            OntologyExplorationDocumentRecord.status == "current",
            OntologyExplorationDocumentRecord.is_deleted.is_(False),
        )
        .order_by(desc(OntologyExplorationDocumentRecord.version))
    )).first()
    if record is None:
        raise ontology_error(
            "exploration_document_not_found",
            "还没有需求文档，请先生成需求文档再生成草稿",
            {"context_id": context_id},
        )
    return record


async def generate_draft(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    document_id: UUID | None = None,
    *,
    workspace_id: UUID,
) -> ExplorationDraftItem:
    """把画布转换为草稿留档；旧 pending 一律转 discarded。"""
    await db.refresh(context, with_for_update={"key_share": True})
    state = _state(context)
    canvas = canvas_ops.normalize_canvas(state.canvas)
    doc = await _require_current_document(db, context.id, document_id)
    records = await _questions(db, context.id)
    readiness = gate_ops.evaluate_gates(canvas, _gate_question_rows(records))
    if not readiness["ready"]:
        raise ontology_error(
            "exploration_gates_blocked",
            "质量门还有阻塞项，不能生成草稿",
            {
                "blocking_count": readiness["blocking_count"],
                "current_gate": readiness["current_gate"],
            },
        )
    fingerprint = canvas_ops.canvas_fingerprint(canvas)
    if doc.canvas_fingerprint != fingerprint:
        raise ontology_error(
            "exploration_draft_document_stale",
            "需求文档已过期，请重新生成文档后再转草稿",
            {"document_id": doc.id},
        )
    target = await _resolve_target(db, context, user_id, workspace_id)
    # 取上一份 pending 的 id_map 保持 UUID 稳定
    prev = (await db.scalars(
        select(OntologyExplorationDraftRecord)
        .where(
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.is_deleted.is_(False),
        )
        .order_by(desc(OntologyExplorationDraftRecord.version))
    )).first()
    used_ids = dict(prev.id_map or {}) if prev is not None else {}
    conv_result = converter.convert(
        canvas,
        used_ids=used_ids,
        document_id=doc.id,
        session_id=context.session_id,
    )
    candidate = conv_result["snapshot"]
    errors = snap.validate_snapshot(candidate) + structure_issues(candidate)
    if errors:
        raise ontology_error("validation_failed", "生成的本体草稿存在结构问题", {"errors": errors})
    _, conflicts = converter.merge_into(target.snapshot, candidate)
    # 旧 pending → discarded
    await db.execute(
        update(OntologyExplorationDraftRecord)
        .where(
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.status == "pending",
        )
        .values(status="discarded")
    )
    version = int(
        await db.scalar(
            select(func.max(OntologyExplorationDraftRecord.version)).where(
                OntologyExplorationDraftRecord.context_id == context.id
            )
        )
        or 0
    ) + 1
    doc_fingerprint = sha256_text(canonical_json(doc.markdown))
    record = OntologyExplorationDraftRecord(
        context_id=context.id,
        version=version,
        document_id=doc.id,
        canvas_fingerprint=fingerprint,
        document_fingerprint=doc_fingerprint,
        snapshot=candidate,
        id_map=conv_result["id_map"],
        created_items=conv_result["created"],
        skipped_items=conv_result["skipped"],
        warnings=conv_result["warnings"],
        conflicts=conflicts,
        status="pending",
        created_by=user_id,
    )
    db.add(record)
    await db.flush()
    return _draft_item(record, False)


async def list_drafts(
    db: AsyncSession, context: SessionContextRecord
) -> list[ExplorationDraftSummary]:
    state = _state(context)
    canvas = canvas_ops.normalize_canvas(state.canvas)
    stmt = (
        select(OntologyExplorationDraftRecord)
        .where(
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.is_deleted.is_(False),
        )
        .order_by(desc(OntologyExplorationDraftRecord.version))
    )
    return [
        _draft_summary(r, _draft_stale(r, canvas)) for r in await db.scalars(stmt)
    ]


async def draft_detail(
    db: AsyncSession, context: SessionContextRecord, draft_id: UUID
) -> ExplorationDraftItem:
    record = (await db.scalars(
        select(OntologyExplorationDraftRecord).where(
            OntologyExplorationDraftRecord.id == draft_id,
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.is_deleted.is_(False),
        )
    )).first()
    if record is None:
        raise ontology_error(
            "exploration_draft_not_found", details={"draft_id": draft_id}
        )
    state = _state(context)
    return _draft_item(record, _draft_stale(record, state.canvas))


async def apply_draft(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
    draft_id: UUID,
    selected_ids: list[str] | None = None,
) -> ExplorationDraftItem:
    """复检所选草稿元素后，在同一事务保存版本结构与完整业务语义。"""
    from ontology.workspace import WorkspaceService

    # 先锁画布，再锁留档和目标版本，避免按旧画布应用或并发覆盖版本。
    await db.refresh(context, with_for_update={"key_share": True})
    stmt = (
        select(OntologyExplorationDraftRecord)
        .where(
            OntologyExplorationDraftRecord.id == draft_id,
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.is_deleted.is_(False),
        )
        .with_for_update(key_share=True)
        .execution_options(populate_existing=True)
    )
    record = (await db.scalars(stmt)).first()
    if record is None:
        raise ontology_error(
            "exploration_draft_not_found", details={"draft_id": draft_id}
        )
    if record.status != "pending":
        raise ontology_error(
            "exploration_draft_not_pending",
            f"该草稿留档已{record.status}，不能应用",
            {"draft_id": draft_id, "status": record.status},
        )
    state = _state(context)
    canvas = canvas_ops.normalize_canvas(state.canvas)
    if _draft_stale(record, canvas):
        raise ontology_error(
            "exploration_draft_stale",
            "画布已变化，该草稿留档已过期，请重新生成草稿",
            {"draft_id": draft_id},
        )
    doc = await _require_current_document(db, context.id, record.document_id)
    if (
        doc.canvas_fingerprint != record.canvas_fingerprint
        or sha256_text(canonical_json(doc.markdown)) != record.document_fingerprint
    ):
        raise ontology_error(
            "exploration_draft_document_stale",
            "需求文档与该草稿留档不一致，请重新生成草稿",
            {"draft_id": draft_id, "document_id": doc.id},
        )
    # 二次门禁：防止中间状态蒙混
    records = await _questions(db, context.id)
    readiness = gate_ops.evaluate_gates(canvas, _gate_question_rows(records))
    if not readiness["ready"]:
        raise ontology_error(
            "exploration_gates_blocked",
            "应用前质量门重新校验未通过",
            {"blocking_count": readiness["blocking_count"]},
        )
    service = OntologyService(db)
    ontology = await service.get_ontology(workspace_id, state.ontology_id, for_update=True)
    version = await service.get_version(
        ontology, context.target_id or state.version_id, for_update=True
    )
    # 工具前置校验可能已加载目标对象，合并必须使用加锁后的版本内容。
    await db.refresh(version)
    _require_editable(version)
    snapshot_to_apply = snap.normalize_snapshot(record.snapshot)
    if selected_ids:
        ids_set = set(selected_ids)
        available = {item["id"] for items in snapshot_to_apply.values() for item in items}
        unknown = ids_set - available
        if unknown:
            raise ontology_error("validation_failed", "选择了草稿中不存在的元素", {
                "ids": sorted(unknown),
            })
        for collection, items in snapshot_to_apply.items():
            snapshot_to_apply[collection] = [item for item in items if item["id"] in ids_set]
    ws = WorkspaceService(db)
    merged, conflicts = converter.merge_into(version.snapshot or {}, snapshot_to_apply)
    if conflicts:
        raise ontology_error("conflict", "选择的草稿元素与目标版本冲突", {"conflicts": conflicts})
    applied_ids = {
        item["id"] for items in snapshot_to_apply.values() for item in items
    }
    errors = [issue for issue in structure_issues(merged) if issue["id"] in applied_ids]
    if errors:
        raise ontology_error(
            "validation_failed", "所选草稿元素的引用不完整", {"errors": errors}
        )
    await ws.commit_exploration_snapshot(
        version,
        merged,
        document_title=doc.title,
        document_md=doc.markdown,
        canvas=canvas,
        session_id=context.session_id,
    )
    record.status = "applied"
    record.target_version_id = version.id
    await db.flush()
    return _draft_item(record, False)


async def _draft_context(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
) -> SessionContextRecord:
    return await _document_context(db, workspace_id, user_id, ontology_id, session_id)


async def generate_session_draft(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
    document_id: UUID | None = None,
) -> ExplorationDraftItem:
    context = await _writable_exploration_context(
        db, workspace_id, user_id, ontology_id, session_id
    )
    return await generate_draft(db, context, user_id, document_id, workspace_id=workspace_id)


async def session_drafts(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
) -> list[ExplorationDraftSummary]:
    context = await _draft_context(db, workspace_id, user_id, ontology_id, session_id)
    return await list_drafts(db, context)


async def session_draft(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
    draft_id: UUID,
) -> ExplorationDraftItem:
    context = await _draft_context(db, workspace_id, user_id, ontology_id, session_id)
    return await draft_detail(db, context, draft_id)


async def apply_session_draft(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    session_id: UUID,
    draft_id: UUID,
    selected_ids: list[str] | None = None,
) -> ExplorationDraftItem:
    context = await _writable_exploration_context(
        db, workspace_id, user_id, ontology_id, session_id
    )
    return await apply_draft(db, context, user_id, workspace_id, draft_id, selected_ids)


# ------------------------------------------------------------------ 上下文类型注册


async def _resolve_target(
    db: AsyncSession,
    context: SessionContextRecord | SessionContextView,
    _user_id: UUID,
    workspace_id: UUID,
) -> OntologyVersionRecord:
    state = _state(context)
    service = OntologyService(db)
    ontology = await service.get_ontology(workspace_id, state.ontology_id)
    version = await service.get_version(ontology, context.target_id or state.version_id)
    _require_editable(version)
    return version


async def _authorized_canvas(
    db: AsyncSession,
    context: SessionContextView,
    user_id: UUID,
    workspace_id: UUID,
) -> ExplorationState:
    """按当前权限和编辑中版本读取材料，主代理与协作成员使用相同的目标校验。"""
    await AuthorizationService(db).require(workspace_id, user_id, Permission.ONTOLOGY_READ)
    version = await _resolve_target(db, context, user_id, workspace_id)
    state = _state(context)
    if context.target_kind != TARGET_KIND or version.id != state.version_id:
        raise AgentException.message("本轮业务画布目标版本已变化", status_code=409)
    state.canvas = canvas_ops.normalize_canvas(state.canvas)
    state.canvas_version = state.canvas["revision"]
    state.version_number = version.version_number
    return state


async def _collaboration_source(
    db: AsyncSession,
    context: SessionContextView,
    turn_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> CollaborationSource:
    """完整的草稿数据和文档不分发给成员。"""
    state = await _authorized_canvas(db, context, user_id, workspace_id)
    details = {
        "ontology_id": state.ontology_id,
        "ontology_name": state.ontology_name,
        "version_id": state.version_id,
        "version_number": state.version_number,
        "canvas_version": state.canvas_version,
        "open_blocking": state.open_blocking,
        "open_advisory": state.open_advisory,
        "canvas": state.canvas,
    }
    return CollaborationSource("本体配置画布", details)


async def _can_write(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
) -> bool:
    try:
        await SessionService(db).require_write_access(context.session_id, user_id, workspace_id)
        return True
    except AgentException:
        return False


async def question_ledger(
    db: AsyncSession, context_id: UUID, canvas: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """一次读取同时生成门禁和问题列表，优先展示阻塞项，再列建议和已处理记录。"""
    records = await _questions(db, context_id)
    rows = _gate_question_rows(records)
    readiness = gate_ops.evaluate_gates(canvas, rows)
    gaps: dict[str, str] = {}
    for gate in readiness["gates"]:
        if gate["key"] == "questions":
            for issue in gate["blocking"]:
                if issue["code"] == "exploration_question_answer_unapplied":
                    gaps[issue["id"]] = issue["message"]
    for row, record in zip(rows, records, strict=True):
        row["options"] = list(record.options or [])
        row["suggestion"] = record.suggestion
        if row["id"] in gaps:
            row["gate_issue"] = gaps[row["id"]]
    rows.sort(key=lambda row: (
        row["status"] != "open" and "gate_issue" not in row,
        row["kind"] != "blocking",
        row["status"] != "open",
    ))
    return readiness, rows


async def _prompt_material(
    db: AsyncSession, context: SessionContextView, user_id: UUID, workspace_id: UUID,
) -> str:
    """账本和版本随请求更新，绕开历史摘要和缓存的未决计数。"""
    state = await _authorized_canvas(db, context, user_id, workspace_id)
    readiness, rows = await question_ledger(db, context.id, state.canvas)
    pending = [row for row in rows if row["status"] == "open" or "gate_issue" in row]
    summary = {
        "ontology_name": state.ontology_name[:200],
        "version_id": state.version_id,
        "version_number": state.version_number,
        "canvas_version": state.canvas_version,
        "counts": canvas_ops.canvas_counts(state.canvas),
        "ready": readiness["ready"],
        "blocking_count": readiness["blocking_count"],
        "current_gate": readiness["current_gate"],
        "gate_summary": gate_ops.prompt_summary(readiness)[:1200],
        "open_count": sum(row["status"] == "open" for row in pending),
        "unapplied_count": sum("gate_issue" in row for row in pending),
    }
    return render_exploration_material(summary, pending)


_EXPLORATION_CONTEXT_KIND = ContextKind(
    key=EXPLORATION_KIND,
    target_kind=TARGET_KIND,
    state_model=ExplorationState,
    tool_pack=EXPLORATION_TOOLS,
    builtin_skills=("ontology-modeling",),
    prompt_fragment=render_exploration,
    prompt_limits=EXPLORATION_LIMITS,
    prompt_material=_prompt_material,
    resolve_target=_resolve_target,
    can_write=_can_write,
    collaboration_source=_collaboration_source,
)
register_context_kind(_EXPLORATION_CONTEXT_KIND)


def require_kind() -> ContextKind:
    return _EXPLORATION_CONTEXT_KIND
