"""业务澄清领域服务：上下文创建 / 切换、画布读写、澄清账本。

画布只经工具写；REST 只读。所有写入落在绑定的编辑中草稿的 session_contexts.state，
应用阶段才经现有语义层写进版本。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from pydantic import ValidationError
from sqlalchemy import desc, func, select, update
from sqlalchemy.orm import Session

from core.errors import AgentException
from ontology import snapshot as snap
from ontology.snapshot import canonical_json, sha256_text
from ontology.errors import ontology_error
from ontology.exploration import EXPLORATION_KIND, EXPLORATION_TOOLS, TARGET_KIND
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import converter
from ontology.exploration import gates as gate_ops
from ontology.exploration.models import (
    QUESTION_KINDS,
    OntologyExplorationDocumentRecord,
    OntologyExplorationDraftRecord,
    OntologyExplorationQuestionRecord,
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
from ontology.models import OntologyVersionRecord
from ontology.service import OntologyService, iso
from session.contexts import ContextKind, active_context, register_context_kind
from session.models import SessionContextRecord, SessionRecord
from session.service import SessionService


def _state(context: SessionContextRecord) -> ExplorationState:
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
        kind=record.kind,  # type: ignore[arg-type]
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


def _open_counts(db: Session, context_id: int) -> dict[str, int]:
    rows = db.execute(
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
    ).all()
    counts = {"blocking": 0, "advisory": 0}
    for kind, count in rows:
        counts[str(kind)] = int(count)
    return counts


def _blocking_open(db: Session, context_id: int) -> int:
    return _open_counts(db, context_id)["blocking"]


def _sync_question_counts(db: Session, context: SessionContextRecord) -> None:
    """把账本里 open 的问题数写回 state，供系统提示与门禁摘要读取。"""
    counts = _open_counts(db, context.id)
    state = _state(context)
    state.open_blocking = counts["blocking"]
    state.open_advisory = counts["advisory"]
    context.state = state.model_dump()


def _questions(db: Session, context_id: int) -> list[OntologyExplorationQuestionRecord]:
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
    return list(db.scalars(stmt))


def _latest_context(db: Session, session_id: int) -> SessionContextRecord | None:
    current = active_context(db, session_id)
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
    return db.scalars(stmt).first()


def _initial_canvas(version: OntologyVersionRecord) -> dict[str, Any]:
    semantic = version.semantic or {}
    raw = semantic.get("canvas") if isinstance(semantic, Mapping) else None
    if isinstance(raw, Mapping) and any(raw.get(kind) for kind in canvas_ops.CANVAS_KINDS):
        return canvas_ops.normalize_canvas(raw)
    return canvas_ops.canvas_from_snapshot(version.snapshot)


def create_session(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    draft_version_id: int,
    title: str | None = None,
) -> ExplorationSessionDetail:
    """新建探索会话：复用 sessions，额外写一条 active 上下文并初始化画布。"""
    service = OntologyService(db)
    ontology = service.get_ontology(workspace_id, ontology_id)
    version = service.get_version(ontology, draft_version_id)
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
    session = SessionService(db).create(
        title=title or f"{ontology.name} · {version.version_number} 业务澄清",
        model_name=None,
        system_prompt=None,
        metadata={"exploration": {"ontology_id": ontology.id, "version_id": version.id}},
        user_id=user_id,
        workspace_id=workspace_id,
    )
    context = SessionContextRecord(
        session_id=session.id,
        kind=EXPLORATION_KIND,
        target_kind=TARGET_KIND,
        target_id=version.id,
        state=state.model_dump(),
        state_version=1,
        revision=state.canvas_version,
        status="active",
        created_by=user_id,
    )
    db.add(context)
    db.flush()
    return session_detail(db, workspace_id, user_id, ontology_id, session.id)


def list_sessions(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    draft_version_id: int | None = None,
) -> list[ExplorationSessionItem]:
    service = OntologyService(db)
    ontology = service.get_ontology(workspace_id, ontology_id)
    versions = service.repo.list_versions_light(ontology.id)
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
    for context in db.scalars(stmt):
        session = db.get(SessionRecord, context.session_id)
        if session is None or session.is_deleted:
            continue
        if not session_service.check_access(session, user_id, workspace_id):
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
                blocking_open=_blocking_open(db, context.id),
                updated_at=context.updated_at,
            )
        )
    return items


def session_detail(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
) -> ExplorationSessionDetail:
    session_service = SessionService(db)
    session = session_service.require_read_access(session_id, user_id, workspace_id)
    context = _latest_context(db, session_id)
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
    records = _questions(db, context.id)
    questions = [_question_item(item) for item in records]
    readiness = gate_ops.evaluate_gates(canvas, [item.model_dump() for item in questions])
    # 目标被删除或已发布时仍能读历史画布，但明确标成只读，不让后续写入。
    editable = False
    try:
        ontology = OntologyService(db).get_ontology(workspace_id, ontology_id)
        version = OntologyService(db).get_version(ontology, state.version_id)
        editable = version.node_kind == "draft" and version.lifecycle_status == "editing"
    except AgentException:
        editable = False
    return ExplorationSessionDetail(
        session_id=session.id,
        title=session.title,
        session_status=session_service.status_of(session),
        editable=editable,
        ontology_id=state.ontology_id,
        ontology_name=state.ontology_name,
        version_number=state.version_number,
        context=_context_item(context),
        canvas=canvas,
        counts=canvas_ops.canvas_counts(canvas),
        blocking_open=_blocking_open(db, context.id),
        readiness=GateSummary.model_validate(readiness),
        questions=questions,
    )


def canvas_response(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
) -> CanvasResponse:
    detail = session_detail(db, workspace_id, user_id, ontology_id, session_id)
    return CanvasResponse(
        context_id=detail.context.id,
        canvas=detail.canvas,
        canvas_version=int(detail.canvas.get("revision") or 0),
        counts=detail.counts,
        blocking_open=detail.blocking_open,
        readiness=detail.readiness,
        editable=detail.editable,
    )


def activate_context(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
    context_id: int,
) -> ExplorationSessionDetail:
    """切换会话的 active 上下文；旧的挂起保留画布与未决问题。"""
    SessionService(db).require_write_access(session_id, user_id, workspace_id)
    context = db.scalars(
        select(SessionContextRecord).where(
            SessionContextRecord.id == context_id,
            SessionContextRecord.session_id == session_id,
            SessionContextRecord.is_deleted.is_(False),
        )
    ).first()
    if context is None:
        raise ontology_error(
            "exploration_context_not_found", details={"context_id": context_id}
        )
    state = _state(context)
    if state.ontology_id != ontology_id:
        raise ontology_error(
            "exploration_context_not_found",
            "该上下文不属于这个本体",
            {"context_id": context_id},
        )
    kind = require_kind()
    kind.resolve_target(db, context, user_id, workspace_id)
    for item in db.scalars(
        select(SessionContextRecord).where(
            SessionContextRecord.session_id == session_id,
            SessionContextRecord.status == "active",
            SessionContextRecord.id != context_id,
            SessionContextRecord.is_deleted.is_(False),
        )
    ):
        item.status = "suspended"
    context.status = "active"
    db.flush()
    return session_detail(db, workspace_id, user_id, ontology_id, session_id)


def resolve_question(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
    question_id: int,
    answer: str,
) -> QuestionItem:
    SessionService(db).require_write_access(session_id, user_id, workspace_id)
    context = _latest_context(db, session_id)
    if context is None or _state(context).ontology_id != ontology_id:
        raise ontology_error(
            "exploration_context_not_found", details={"session_id": session_id}
        )
    record = db.scalars(
        select(OntologyExplorationQuestionRecord).where(
            OntologyExplorationQuestionRecord.id == question_id,
            OntologyExplorationQuestionRecord.context_id == context.id,
            OntologyExplorationQuestionRecord.is_deleted.is_(False),
        )
    ).first()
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
    db.flush()
    _sync_question_counts(db, context)
    db.flush()
    return _question_item(record)


# ------------------------------------------------------------------ 工具侧写入


def _normalized(text: str) -> str:
    return " ".join(text.split()).strip()


def raise_questions(
    db: Session, context: SessionContextRecord, questions: Sequence[Mapping[str, Any]]
) -> list[OntologyExplorationQuestionRecord]:
    """登记澄清账本；同题按归一化文本 + 目标去重，已销账的重新打开。"""
    records: list[OntologyExplorationQuestionRecord] = []
    for item in questions:
        question = _normalized(str(item.get("question") or ""))
        if not question:
            raise ontology_error("validation_failed", "问题的 question 不能为空")
        kind = str(item.get("kind") or "advisory")
        if kind not in QUESTION_KINDS:
            raise ontology_error(
                "validation_failed", f"问题级别必须是 {' / '.join(QUESTION_KINDS)}"
            )
        target = dict(item.get("target") or {})
        options = [str(option) for option in item.get("options") or []]
        suggestion = str(item.get("suggestion") or "")
        fingerprint = snap.sha256_text(
            snap.canonical_json({"question": question, "kind": kind, "target": target})
        )
        record = db.scalars(
            select(OntologyExplorationQuestionRecord).where(
                OntologyExplorationQuestionRecord.context_id == context.id,
                OntologyExplorationQuestionRecord.fingerprint == fingerprint,
            )
        ).first()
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
        db.flush()
        records.append(record)
    _sync_question_counts(db, context)
    db.flush()
    return records


def resolve_questions(
    db: Session,
    context: SessionContextRecord,
    user_id: int,
    answers: Sequence[Mapping[str, Any]],
) -> list[OntologyExplorationQuestionRecord]:
    records: list[OntologyExplorationQuestionRecord] = []
    for item in answers:
        question_id = int(item.get("id") or 0)
        answer = str(item.get("answer") or "").strip()
        if not question_id or not answer:
            raise ontology_error("validation_failed", "销账需要 id 与非空 answer")
        record = db.scalars(
            select(OntologyExplorationQuestionRecord).where(
                OntologyExplorationQuestionRecord.id == question_id,
                OntologyExplorationQuestionRecord.context_id == context.id,
                OntologyExplorationQuestionRecord.is_deleted.is_(False),
            )
        ).first()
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
        db.flush()
        records.append(record)
    _sync_question_counts(db, context)
    db.flush()
    return records


def save_canvas(
    db: Session, context: SessionContextRecord, canvas: Mapping[str, Any]
) -> dict[str, Any]:
    """把工具算好的新画布写回 state；revision 同时镜像到会话上下文列。"""
    normalized = canvas_ops.normalize_canvas(canvas)
    state = _state(context)
    state.canvas = normalized
    state.canvas_version = int(normalized["revision"])
    context.state = state.model_dump()
    context.revision = state.canvas_version
    db.flush()
    return normalized


# ------------------------------------------------------------------ 需求文档


def _cell(value: Any) -> str:
    text = " ".join(str(value or "").split())
    return text.replace("|", "\\|") or "—"


def _display(item: Mapping[str, Any]) -> str:
    return str(item.get("display_name") or item.get("name") or "").strip()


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
        attributes = obj.get("attributes") or []
        if attributes:
            lines.append("| 属性 | 类型 | 必填 | 枚举 |")
            lines.append("| --- | --- | --- | --- |")
            for attribute in attributes:
                enum = "、".join(str(item) for item in attribute.get("enum") or [])
                lines.append(
                    f"| {_cell(attribute.get('name'))} | {_cell(attribute.get('type_hint'))} "
                    f"| {'是' if attribute.get('required') else '否'} | {_cell(enum)} |"
                )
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
        if behavior.get("inputs"):
            lines.append(f"  - 输入：{'、'.join(str(item) for item in behavior['inputs'])}")
        if behavior.get("constraints"):
            lines.append(f"  - 约束：{'、'.join(str(item) for item in behavior['constraints'])}")
        if behavior.get("needs_approval"):
            lines.append("  - 需要审批")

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


def _open_question_rows(
    db: Session, context_id: int
) -> list[dict[str, Any]]:
    return [
        {
            "id": record.id,
            "kind": record.kind,
            "question": record.question,
            "status": record.status,
        }
        for record in _questions(db, context_id)
        if record.status == "open"
    ]


def generate_document(
    db: Session,
    context: SessionContextRecord,
    user_id: int,
    title: str | None = None,
    force: bool = False,
) -> ExplorationDocumentItem:
    """门禁通过才生成；force 时记录未过的门。旧 current 一律转 superseded。"""
    state = _state(context)
    canvas = canvas_ops.normalize_canvas(state.canvas)
    records = _questions(db, context.id)
    readiness = gate_ops.evaluate_gates(canvas, _open_question_rows(db, context.id))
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
        db.scalar(
            select(func.max(OntologyExplorationDocumentRecord.version)).where(
                OntologyExplorationDocumentRecord.context_id == context.id
            )
        )
        or 0
    ) + 1
    db.execute(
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
    db.flush()
    return _document_item(record, False)


def list_documents(db: Session, context: SessionContextRecord) -> list[ExplorationDocumentSummary]:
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
    return [_document_summary(record, _is_stale(record, canvas)) for record in db.scalars(stmt)]


def document_detail(
    db: Session, context: SessionContextRecord, document_id: int
) -> ExplorationDocumentItem:
    record = db.scalars(
        select(OntologyExplorationDocumentRecord).where(
            OntologyExplorationDocumentRecord.id == document_id,
            OntologyExplorationDocumentRecord.context_id == context.id,
            OntologyExplorationDocumentRecord.is_deleted.is_(False),
        )
    ).first()
    if record is None:
        raise ontology_error(
            "exploration_document_not_found", details={"document_id": document_id}
        )
    state = _state(context)
    return _document_item(record, _is_stale(record, state.canvas))


def _document_context(
    db: Session, workspace_id: int, user_id: int, ontology_id: int, session_id: int
) -> SessionContextRecord:
    SessionService(db).require_read_access(session_id, user_id, workspace_id)
    context = _latest_context(db, session_id)
    if context is None or context.kind != EXPLORATION_KIND:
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


def generate_session_document(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
    title: str | None = None,
    force: bool = False,
) -> ExplorationDocumentItem:
    SessionService(db).require_write_access(session_id, user_id, workspace_id)
    context = _document_context(db, workspace_id, user_id, ontology_id, session_id)
    return generate_document(db, context, user_id, title, force)


def session_documents(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
) -> list[ExplorationDocumentSummary]:
    context = _document_context(db, workspace_id, user_id, ontology_id, session_id)
    return list_documents(db, context)


def session_document(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
    document_id: int,
) -> ExplorationDocumentItem:
    context = _document_context(db, workspace_id, user_id, ontology_id, session_id)
    return document_detail(db, context, document_id)


# ------------------------------------------------------------------ 草稿生成与应用


def _draft_summary(
    record: "OntologyExplorationDraftRecord", stale: bool
) -> "ExplorationDraftSummary":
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
    record: "OntologyExplorationDraftRecord", stale: bool
) -> "ExplorationDraftItem":
    return ExplorationDraftItem(
        **_draft_summary(record, stale).model_dump(),
        created_items=[dict(item) for item in record.created_items or []],
        skipped_items=[dict(item) for item in record.skipped_items or []],
        warnings=[str(item) for item in record.warnings or []],
        conflicts=[dict(item) for item in record.conflicts or []],
    )


def _draft_stale(
    record: "OntologyExplorationDraftRecord", canvas: Mapping[str, Any]
) -> bool:
    return record.canvas_fingerprint != canvas_ops.canvas_fingerprint(canvas)


def _require_current_document(
    db: Session, context_id: int, document_id: int | None
) -> "OntologyExplorationDocumentRecord":
    if document_id is not None:
        record = db.scalars(
            select(OntologyExplorationDocumentRecord).where(
                OntologyExplorationDocumentRecord.id == document_id,
                OntologyExplorationDocumentRecord.context_id == context_id,
                OntologyExplorationDocumentRecord.is_deleted.is_(False),
            )
        ).first()
        if record is None:
            raise ontology_error(
                "exploration_document_not_found", details={"document_id": document_id}
            )
        return record
    record = db.scalars(
        select(OntologyExplorationDocumentRecord)
        .where(
            OntologyExplorationDocumentRecord.context_id == context_id,
            OntologyExplorationDocumentRecord.status == "current",
            OntologyExplorationDocumentRecord.is_deleted.is_(False),
        )
        .order_by(desc(OntologyExplorationDocumentRecord.version))
    ).first()
    if record is None:
        raise ontology_error(
            "exploration_document_not_found",
            "还没有需求文档，请先生成需求文档再生成草稿",
            {"context_id": context_id},
        )
    return record


def generate_draft(
    db: Session,
    context: "SessionContextRecord",
    user_id: int,
    document_id: int | None = None,
) -> "ExplorationDraftItem":
    """把画布转换为草稿留档；旧 pending 一律转 discarded。"""
    state = _state(context)
    canvas = canvas_ops.normalize_canvas(state.canvas)
    doc = _require_current_document(db, context.id, document_id)
    readiness = gate_ops.evaluate_gates(
        canvas, _open_question_rows(db, context.id)
    )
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
    # 取上一份 pending 的 id_map 保持 UUID 稳定
    prev = db.scalars(
        select(OntologyExplorationDraftRecord)
        .where(
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.is_deleted.is_(False),
        )
        .order_by(desc(OntologyExplorationDraftRecord.version))
    ).first()
    used_ids = dict(prev.id_map or {}) if prev is not None else {}
    conv_result = converter.convert(
        canvas,
        used_ids=used_ids,
        document_id=doc.id,
        session_id=context.session_id,
    )
    # 旧 pending → discarded
    db.execute(
        update(OntologyExplorationDraftRecord)
        .where(
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.status == "pending",
        )
        .values(status="discarded")
    )
    version = int(
        db.scalar(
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
        snapshot=conv_result["snapshot"],
        id_map=conv_result["id_map"],
        created_items=conv_result["created"],
        skipped_items=conv_result["skipped"],
        warnings=conv_result["warnings"],
        conflicts=conv_result["conflicts"],
        status="pending",
        created_by=user_id,
    )
    db.add(record)
    db.flush()
    return _draft_item(record, False)


def list_drafts(
    db: Session, context: "SessionContextRecord"
) -> list["ExplorationDraftSummary"]:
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
        _draft_summary(r, _draft_stale(r, canvas)) for r in db.scalars(stmt)
    ]


def draft_detail(
    db: Session, context: "SessionContextRecord", draft_id: int
) -> "ExplorationDraftItem":
    record = db.scalars(
        select(OntologyExplorationDraftRecord).where(
            OntologyExplorationDraftRecord.id == draft_id,
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.is_deleted.is_(False),
        )
    ).first()
    if record is None:
        raise ontology_error(
            "exploration_draft_not_found", details={"draft_id": draft_id}
        )
    state = _state(context)
    return _draft_item(record, _draft_stale(record, state.canvas))


def apply_draft(
    db: Session,
    context: "SessionContextRecord",
    user_id: int,
    workspace_id: int,
    draft_id: int,
    selected_ids: list[str] | None = None,
) -> "ExplorationDraftItem":
    """把草稿快照合并进绑定的编辑中草稿版本；二次门禁校验；写 target_version_id。"""
    from ontology.workspace import WorkspaceService

    record = db.scalars(
        select(OntologyExplorationDraftRecord).where(
            OntologyExplorationDraftRecord.id == draft_id,
            OntologyExplorationDraftRecord.context_id == context.id,
            OntologyExplorationDraftRecord.is_deleted.is_(False),
        )
    ).first()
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
    # 二次门禁：防止中间状态蒙混
    readiness = gate_ops.evaluate_gates(canvas, _open_question_rows(db, context.id))
    if not readiness["ready"]:
        raise ontology_error(
            "exploration_gates_blocked",
            "应用前质量门重新校验未通过",
            {"blocking_count": readiness["blocking_count"]},
        )
    service = OntologyService(db)
    ontology = service.get_ontology(workspace_id, state.ontology_id)
    version = service.get_version(ontology, int(context.target_id or state.version_id))
    _require_editable(version)
    snapshot_to_apply: dict[str, Any] = dict(record.snapshot or {})
    if selected_ids:
        ids_set = set(selected_ids)
        for coll in ("object_types", "link_types", "actions", "functions", "sentinels"):
            snapshot_to_apply[coll] = [
                item for item in snapshot_to_apply.get(coll, [])
                if str(item.get("id", "")) in ids_set
            ]
    ws = WorkspaceService(db)
    merged, conflicts = converter.merge_into(version.snapshot or {}, snapshot_to_apply)
    ws._commit_snapshot(version, merged)
    service.repo.touch(ontology.id)
    record.status = "applied"
    record.target_version_id = version.id
    if conflicts:
        record.conflicts = list(record.conflicts or []) + conflicts
    db.flush()
    return _draft_item(record, False)


def _draft_context(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
) -> "SessionContextRecord":
    return _document_context(db, workspace_id, user_id, ontology_id, session_id)


def generate_session_draft(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
    document_id: int | None = None,
) -> "ExplorationDraftItem":
    SessionService(db).require_write_access(session_id, user_id, workspace_id)
    context = _draft_context(db, workspace_id, user_id, ontology_id, session_id)
    return generate_draft(db, context, user_id, document_id)


def session_drafts(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
) -> list["ExplorationDraftSummary"]:
    context = _draft_context(db, workspace_id, user_id, ontology_id, session_id)
    return list_drafts(db, context)


def session_draft(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
    draft_id: int,
) -> "ExplorationDraftItem":
    context = _draft_context(db, workspace_id, user_id, ontology_id, session_id)
    return draft_detail(db, context, draft_id)


def apply_session_draft(
    db: Session,
    workspace_id: int,
    user_id: int,
    ontology_id: int,
    session_id: int,
    draft_id: int,
    selected_ids: list[str] | None = None,
) -> "ExplorationDraftItem":
    SessionService(db).require_write_access(session_id, user_id, workspace_id)
    context = _draft_context(db, workspace_id, user_id, ontology_id, session_id)
    return apply_draft(db, context, user_id, workspace_id, draft_id, selected_ids)


# ------------------------------------------------------------------ 上下文类型注册


def _resolve_target(
    db: Session,
    context: SessionContextRecord,
    user_id: int,
    workspace_id: int,
) -> OntologyVersionRecord:
    state = _state(context)
    service = OntologyService(db)
    ontology = service.get_ontology(workspace_id, state.ontology_id)
    version = service.get_version(ontology, int(context.target_id or state.version_id))
    _require_editable(version)
    return version


def _can_write(
    db: Session,
    context: SessionContextRecord,
    user_id: int,
    workspace_id: int,
) -> bool:
    try:
        SessionService(db).require_write_access(context.session_id, user_id, workspace_id)
        return True
    except AgentException:
        return False


def _prompt(state: Mapping[str, Any]) -> str:
    try:
        canvas = canvas_ops.normalize_canvas(state.get("canvas") or {})
    except AgentException:
        canvas = canvas_ops.empty_canvas()
    counts = canvas_ops.canvas_counts(canvas)
    open_blocking = int(state.get("open_blocking") or 0)
    open_advisory = int(state.get("open_advisory") or 0)
    open_questions = [
        {
            "id": None,
            "kind": "blocking",
            "question": "账本里未解决的阻塞问题",
            "status": "open",
        }
    ] * open_blocking + [
        {
            "id": None,
            "kind": "advisory",
            "question": "账本里未解决的建议问题",
            "status": "open",
        }
    ] * open_advisory
    readiness = gate_ops.evaluate_gates(canvas, open_questions)
    lines = [
        "## 业务澄清工作台",
        f"当前目标：{state.get('ontology_name') or '未命名本体'} · "
        f"{state.get('version_number') or '草稿'}。",
        "画布："
        f"对象 {counts['objects']}、主体 {counts['actors']}、行为 {counts['behaviors']}、"
        f"事件 {counts['events']}、规则 {counts['rules']}、场景 {counts['scenarios']}、"
        f"流程 {counts['processes']}。",
        gate_ops.prompt_summary(readiness),
        "画布是唯一权威：先用 get_canvas_elements 读取，再用 upsert_elements / "
        "remove_elements 增量写入，写入带 expected_canvas_version。",
        "先问清楚业务再建结构。必须停下来让用户选择时用 AskUserQuestion；"
        "可以先假设但需要跨回合追踪的问题用 raise_questions 登记，用户回答后 resolve_questions。",
        "场景与流程只进需求文档，不要硬塞成对象或动作。",
        "质量门全部通过后调用 generate_document 生成需求文档；用户明确要求带缺陷先出文档时才用 force。",
        "需求文档确认后调用 generate_draft 生成草稿；先向用户说明草稿的新增、跳过、警告和冲突，"
        "取得用户明确确认并通过工具审批后，才用 apply_draft(confirm=true) 应用到本体模型。"
        "应用后仍需试跑或发布才会运行生效。",
    ]
    if state.get("open_blocking"):
        lines.append(f"账本还有 {state['open_blocking']} 个未解决的阻塞问题，先销账。")
    return "\n".join(lines)


_EXPLORATION_CONTEXT_KIND = ContextKind(
    key=EXPLORATION_KIND,
    target_kind=TARGET_KIND,
    state_model=ExplorationState,
    tool_pack=EXPLORATION_TOOLS,
    prompt_fragment=_prompt,
    resolve_target=_resolve_target,
    can_write=_can_write,
)
register_context_kind(_EXPLORATION_CONTEXT_KIND)


def require_kind() -> ContextKind:
    return _EXPLORATION_CONTEXT_KIND
