"""同轮画布读写、门禁定位和澄清复核在不同业务定义下使用相同约束。"""

import asyncio
import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid7

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.tool import ToolContext
from ontology.exploration import canvas, gates, service, tools
from ontology.exploration.answer_gates import answered_question_issue
from runtime.execution import commit_tool_batch


@pytest.fixture
def board() -> dict[str, Any]:
    raw = {
        "revision": 3,
        "objects": [
            {"name": "crate"},
            {
                "name": "probe",
                "key_attribute": "tag",
                "attributes": [
                    {"name": "tag", "display_name": "标签", "type_hint": "string"},
                    {"name": "dial", "display_name": "指数", "type_hint": "decimal"},
                ],
            },
        ],
        "events": [
            {
                "name": "warning",
                "description": "延迟 > 24 小时",
                "source": "time",
                "consequences": ["派单"],
            },
        ],
    }
    return canvas.normalize_canvas(raw)


@pytest.fixture
def execution(
    board: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
) -> tuple[ToolContext, SimpleNamespace]:
    db = Mock(spec=AsyncSession)
    db.info = {}
    ctx = ToolContext(session_id=uuid7(), turn_id=uuid7(), user_id=uuid7(), db=db)
    state = {
        "ontology_id": str(uuid7()),
        "version_id": str(uuid7()),
        "version_number": "0.1",
        "ontology_name": "仪表维护",
        "canvas": board,
        "canvas_version": 3,
    }
    context = SimpleNamespace(id=uuid7(), state=state)
    monkeypatch.setattr(tools, "_context", AsyncMock(return_value=(context, ctx.user_id)))
    monkeypatch.setattr(tools, "_read_review_context", AsyncMock(return_value=context))
    monkeypatch.setattr(service, "_questions", AsyncMock(return_value=[]))
    return ctx, context


def test_select_parent_before_nested_paging_and_bound_duplicate_reads(
    execution: tuple[ToolContext, SimpleNamespace],
) -> None:
    ctx, context = execution
    tool = tools.GetCanvasElementsTool()
    args = tools.GetCanvasInput(
        kind="objects", element_name="probe", nested_field="attributes", limit=1,
    )
    first = json.loads(asyncio.run(tool.run(args, ctx)))
    assert first["total"] == 2 and first["next_offset"] == 1
    assert first["items"][0]["name"] == "tag" and first["counts"]["objects"] == 2
    repeated = json.loads(asyncio.run(tool.run(args, ctx)))
    assert repeated["unchanged"] and "items" not in repeated
    assert repeated["read_count"] == 2
    refresh = args.model_copy(update={"include_unchanged": True})
    assert json.loads(asyncio.run(tool.run(refresh, ctx))) == first
    next_page = args.model_copy(update={"offset": 1})
    result = json.loads(asyncio.run(tool.run(next_page, ctx)))
    assert result["next_offset"] is None and result["items"][0]["name"] == "dial"
    ctx.turn_id = uuid7()
    assert json.loads(asyncio.run(tool.run(args, ctx))) == first
    context.state["canvas"]["revision"] += 1
    assert json.loads(asyncio.run(tool.run(args, ctx)))["items"] == first["items"]
    mismatched = tools.GetCanvasInput(kind="objects", element_id=1, element_name="probe")
    assert json.loads(asyncio.run(tool.run(mismatched, ctx)))["total"] == 0
    with pytest.raises(AgentException, match="指定 kind"):
        asyncio.run(tool.run(tools.GetCanvasInput(element_id=1), ctx))


def test_same_turn_reuses_fingerprint_across_committed_tool_batches(
    execution: tuple[ToolContext, SimpleNamespace],
) -> None:
    ctx, _ = execution
    args = tools.GetCanvasInput(kind="objects", element_id=2)

    async def consecutive_batches() -> None:
        async with AsyncSession() as db:
            first = ToolContext(session_id=ctx.session_id, turn_id=ctx.turn_id, db=db)
            second = ToolContext(session_id=ctx.session_id, turn_id=ctx.turn_id, db=db)
            assert "items" in json.loads(await tools.GetCanvasElementsTool().run(args, first))
            await commit_tool_batch(db)
            result = json.loads(await tools.GetCanvasElementsTool().run(args, second))
            assert result["unchanged"] and result["read_count"] == 2

    asyncio.run(consecutive_batches())


def test_candidate_diagnostics_preserve_lock_version_and_content(
    execution: tuple[ToolContext, SimpleNamespace], monkeypatch: pytest.MonkeyPatch,
) -> None:
    ctx, context = execution
    db = ctx.require_db()
    persist = AsyncMock(wraps=service.save_canvas)
    monkeypatch.setattr(service, "save_canvas", persist)
    tool = tools.UpsertElementsTool()
    patch = [{"name": "probe", "key_attribute": "missing"}]
    args = tools.UpsertElementsInput(
        kind="objects", elements=patch, expected_canvas_version=3, preview=True,
    )
    result = json.loads(asyncio.run(tool.run(args, ctx)))
    assert result["preview"] and not result["saved"]
    assert result["canvas_version"] == 3 and context.state["canvas_version"] == 3
    assert context.state["canvas"]["objects"][1]["key_attribute"] == "tag"
    assert result["introduced_count"] > 0
    assert any(i["field"] == "key_attribute" for i in result["blocking_sample"])
    stale = args.model_copy(update={"expected_canvas_version": 2})
    with pytest.raises(AgentException, match="版本已变化"):
        asyncio.run(tool.run(stale, ctx))
    remove = tools.RemoveElementsInput(kind="objects", ids=["probe"], preview=True)
    result = json.loads(asyncio.run(tools.RemoveElementsTool().run(remove, ctx)))
    assert not result["saved"] and result["removed_ids"] == [2]
    assert len(context.state["canvas"]["objects"]) == 2
    persist.assert_not_awaited()
    db.refresh.assert_not_awaited()
    db.flush.assert_not_awaited()
    args = args.model_copy(update={"preview": False})
    receipt = json.loads(asyncio.run(tool.run(args, ctx)))
    assert receipt["saved"] and receipt["canvas_version"] == 4 and not receipt["preview"]
    assert receipt["updated_ids"] == [2] and context.state["canvas_version"] == 4
    noop = args.model_copy(update={"expected_canvas_version": 4})
    result = json.loads(asyncio.run(tool.run(noop, ctx)))
    assert not result["saved"] and result["canvas_version"] == 4
    assert not result["updated_ids"] and result["guidance"]
    persist.assert_awaited_once()
    db.flush.assert_awaited_once()


def test_diagnostics_paginate_and_show_gate_item_and_field(
    execution: tuple[ToolContext, SimpleNamespace],
) -> None:
    ctx, _ = execution
    tool = tools.GetCanvasDiagnosticsTool()
    args = tools.GetCanvasDiagnosticsInput(limit=1)
    data = json.loads(asyncio.run(tool.run(args, ctx)))
    assert data["total"] == data["blocking_count"] > 1 and data["next_offset"] == 1
    args = tools.GetCanvasDiagnosticsInput(gate="objects")
    data = json.loads(asyncio.run(tool.run(args, ctx)))
    assert data["total"] == len(data["items"]) > 0
    assert all(i["gate"] == "objects" for i in data["items"])
    assert any(i["id"] == 1 and i["code"] for i in data["items"])
    with pytest.raises(ValidationError, match="有效质量门"):
        tools.GetCanvasDiagnosticsInput(gate="probe")


@pytest.mark.parametrize("invalid", [
    {"kind": "probe", "field": "tag"},
    {"kind": "objects", "field": "tag"},
    {"kind": "events", "name": "warning", "field": "nonexistent"},
    {"kind": "objects", "id": 0, "field": "dial"},
])
def test_invalid_question_target_is_rejected_before_write(invalid: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        tools.QuestionInput(question="如何解释？", target=invalid)


def test_recheck_event_and_keep_malformed_historical_targets_visible(
    board: dict[str, Any], execution: tuple[ToolContext, SimpleNamespace],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ctx, context = execution
    target = {"kind": "events", "name": "warning", "field": "description"}
    row = {
        "id": str(uuid7()),
        "kind": "blocking",
        "target": target,
        "status": "resolved",
        "question": "延迟超过多少小时需要处理？",
        "answer": "延迟 > 1 天",
    }
    assert answered_question_issue(board, row) is None
    row["answer"] = "延迟 >= 24 小时"
    issue = answered_question_issue(board, row)
    assert issue and issue["target_name"] == "warning" and issue["field"] == "description"
    invalid = {**row, "id": str(uuid7()), "target": {**target, "kind": "warning"}}
    resolved = gates.evaluate_gates(board, [row, invalid])
    questions = next(item for item in resolved["gates"] if item["key"] == "questions")
    assert [i["id"] for i in questions["blocking"]] == [row["id"]]
    assert [i["id"] for i in questions["advisory"]] == [invalid["id"]]
    records = [SimpleNamespace(**r, options=[], suggestion="") for r in [row, invalid]]
    monkeypatch.setattr(service, "_questions", AsyncMock(return_value=records))
    _, ledger = asyncio.run(service.question_ledger(ctx.db, context.id, board))
    assert all(i["gate_issue"] for i in ledger)
    monkeypatch.setattr(service, "resolve_questions", AsyncMock(return_value=records[:1]))
    answer = tools.AnswerInput(id=UUID(row["id"]), answer=row["answer"])
    args = tools.ResolveQuestionsInput(answers=[answer])
    receipt = json.loads(asyncio.run(tools.ResolveQuestionsTool().run(args, ctx)))
    assert receipt[0]["review_issue"] == issue


def test_non_numeric_decisions_need_evidence_in_the_specified_field(
    board: dict[str, Any],
) -> None:
    row = {
        "target": {"kind": "events", "name": "warning", "field": "consequences"},
        "question": "监测后做什么？",
        "answer": "派单",
    }
    assert answered_question_issue(board, row) is None
    row["answer"] = "只记录"
    issue = answered_question_issue(board, row)
    assert issue and issue["code"] == "exploration_question_target_unverified"


def test_rule_threshold_uses_custom_display_and_technical_names(board: dict[str, Any]) -> None:
    row = {
        "target": {"kind": "objects", "name": "probe", "field": "dial"},
        "question": "指数上限是多少？",
        "answer": "指数 <= 24",
    }
    rule = {"name": "cap", "applies_to": "probe", "statement": "probe.dial <= 24"}
    board["rules"] = [rule]
    assert answered_question_issue(board, row) is None
    rule["statement"] = "tag <= 24"
    assert answered_question_issue(board, row) is not None


@pytest.mark.parametrize("answer", ["仅监控", "[]"])
def test_monitor_only_answer_requires_explicit_empty_binding(
    board: dict[str, Any], answer: str,
) -> None:
    row = {
        "target": {"kind": "events", "name": "warning", "field": "response_actions"},
        "question": "监测后需要响应吗？",
        "answer": answer,
    }
    event = board["events"][0]
    for missing in (None, ["dispatch"]):
        if missing is not None:
            event["response_actions"] = missing
        issue = answered_question_issue(board, row)
        assert issue and issue["code"] == "exploration_question_answer_unapplied"
    event["response_actions"] = []
    assert answered_question_issue(board, row) is None
    row["answer"] = '["dispatch"]'
    assert answered_question_issue(board, row) is not None


def test_structured_decisions_verify_false_and_optional_fields(board: dict[str, Any]) -> None:
    board["behaviors"] = [{"id": 1, "name": "adjust", "needs_approval": False}]
    target = {"kind": "behaviors", "name": "adjust", "field": "needs_approval"}
    row = {"target": target, "question": "是否开启？", "answer": "false"}
    assert answered_question_issue(board, row) is None
    board["behaviors"][0]["needs_approval"] = True
    assert answered_question_issue(board, row) is not None
    target["field"] = "state_property"
    row["answer"] = "q_7"
    issue = answered_question_issue(board, row)
    assert issue and "尚未填写" in issue["message"]
