"""从业务画布到草稿，核对同一编译依据的回放和流程、场景缺项定位。"""

from copy import deepcopy
from typing import Any
from uuid import uuid7

import pytest

from ontology.exploration.canvas import canvas_fingerprint, normalize_canvas
from ontology.exploration.draft_logic import DraftPlan, compile_draft
from ontology.exploration.gates import evaluate_gates
from ontology.exploration.schemas import ExplorationState
from ontology.exploration.service import _render_document
from ontology.portable_structure import validate_structure


@pytest.fixture
def board() -> dict[str, Any]:
    request = {
        "name": "leave",
        "display_name": "请假单",
        "key_attribute": "code",
        "attributes": [
            {"name": "code", "display_name": "单号", "type_hint": "string"},
            {"name": "days", "display_name": "天数", "type_hint": "integer"},
            {
                "name": "status", "display_name": "状态", "type_hint": "enum",
                "enum": ["draft", "pending", "approved"],
            },
        ],
    }
    manager = {
        "name": "manager", "display_name": "经理", "kind": "role",
        "responsibilities": ["复核申请", "批准请假"],
    }
    submit = {
        "name": "submit", "display_name": "提交申请", "actor": "manager", "object": "leave",
        "trigger": "代员工提交申请", "outcome": "进入待审批状态",
        "from_state": "draft", "to_state": "pending",
    }
    approve = {
        "name": "approve", "display_name": "批准申请", "actor": "manager", "object": "leave",
        "trigger": "复核材料完成", "outcome": "请假生效",
        "from_state": "pending", "to_state": "approved",
    }
    valid = {
        "name": "positive_days", "kind": "validation", "applies_to": "approve",
        "statement": "请假天数必须为正", "expression": "object.days > 0",
        "error_message": "请检查天数",
    }
    approval = {
        "name": "approval_required", "kind": "approval", "applies_to": "approve",
        "statement": "须经审批才能执行",
    }
    approved = {
        "name": "approved", "source": "approve", "payload": ["code"], "response_actions": [],
    }
    process = {
        "name": "review", "display_name": "请假审批", "goal": "审批请假单",
        "trigger": "代员工申请", "expected_outcome": "请假生效",
        "steps": [
            {
                "seq": 20, "name": "复核", "actor": "manager", "behavior": "approve",
                "inputs": ["待审批单"], "outputs": ["生效记录"],
            },
            {
                "seq": 10, "name": "代交", "actor": "manager", "behavior": "submit",
                "inputs": ["申请材料"], "outputs": ["待审批单"],
            },
        ],
        "branches": [
            {"from_step": 10, "to_step": 20, "kind": "normal", "condition": "材料齐全"},
            {"from_step": 10, "to_step": None, "kind": "exception", "condition": "撤回"},
        ],
        "metrics": [
            {
                "name": "approved_count", "display_name": "通过件数", "formula": "已批准单据数",
                "source_objects": ["leave"], "target": "每日至少一单",
            },
        ],
    }
    scenario = {
        "name": "proxy", "display_name": "代申请", "goal": "代理提交请假", "process_ref": "review",
    }
    data = {
        "objects": [request], "actors": [manager], "behaviors": [submit, approve],
        "rules": [valid, approval], "events": [approved],
        "processes": [process], "scenarios": [scenario],
    }
    return normalize_canvas(data)


@pytest.fixture
def plan() -> DraftPlan:
    actions = [
        {"behavior": name, "checks": [], "effects": [], "unresolved": None}
        for name in ("submit", "approve")
    ]
    monitor = {
        "source_kind": "events", "source_name": "approved",
        "bindings": [{"alias": "l", "object_name": "leave"}], "links": [],
        "condition": "l.status == 'approved'", "trigger": "change", "interval_seconds": None,
        "responses": [],
    }
    data = {"actions": actions, "functions": [], "sentinels": [monitor], "warnings": []}
    return DraftPlan.model_validate(data)


def test_replay_preserves_document_structure_and_identity(
    board: dict[str, Any], plan: DraftPlan,
) -> None:
    original = deepcopy(board)
    state = ExplorationState(
        ontology_id=uuid7(), ontology_name="人事", version_id=uuid7(), version_number="0.1",
    )
    gates = evaluate_gates(board)
    assert len(gates["gates"]) == 10 and gates["ready"]
    document = _render_document(state, board, [], gates, title="请假", forced=False)
    assert document == _render_document(state, board, [], gates, title="请假", forced=False)
    assert document.index("| 10 | 代交") < document.index("| 20 | 复核")
    assert "按规则需要审批" in document
    for fragment in ("材料齐全", "撤回", "通过件数", "每日至少一单", "沿用所属流程", "请假生效"):
        assert fragment in document

    document_id, session_id = uuid7(), uuid7()
    first = compile_draft(board, plan, document_id=document_id, session_id=session_id)
    replay = compile_draft(
        board, plan, document_id=document_id, session_id=session_id, used_ids=first["id_map"],
    )
    assert board == original
    assert canvas_fingerprint(board) == canvas_fingerprint(normalize_canvas(board, revision=9))
    assert first["id_map"] == replay["id_map"]
    assert first["snapshot"] == replay["snapshot"]
    snapshot = first["snapshot"]
    assert not validate_structure(snapshot)
    assert first["coverage"]["compile_ready"] and not first["coverage"]["trial_verified"]
    assert first["coverage"]["paths"] == {"total": 2, "passed": 2, "gaps": []}
    _, approve = snapshot["actions"]
    assert approve["requires_approval"]
    assert approve["source"] == {
        "document_id": str(document_id), "session_id": str(session_id),
        "canvas_kind": "behaviors", "canvas_id": board["behaviors"][1]["id"],
        "actor_canvas_id": board["actors"][0]["id"], "actor_name": "manager", "actor_kind": "role",
    }
    assert approve["validation_function_id"] == snapshot["functions"][0]["id"]
    sentinel, = snapshot["sentinels"]
    assert sentinel["source_action_id"] == approve["id"]
    assert sentinel["muted"] and not sentinel["action_ids"]


def test_action_skeleton_fails_parent_and_inheriting_scenario_only(
    board: dict[str, Any], plan: DraftPlan,
) -> None:
    explicit = {
        "name": "submit_only", "process_ref": "review", "goal": "仅提交申请",
        "steps": ["代交申请"], "actors": ["manager"], "objects": ["leave"],
        "behaviors": ["submit"], "expected_outcome": "等待批准",
    }
    board["scenarios"].append(explicit)
    board["scenarios"][0]["behaviors"] = ["approve"]
    plan.actions.pop()
    result = compile_draft(board, plan)
    assert len(result["snapshot"]["actions"]) == 2
    assert not result["coverage"]["compile_ready"]
    paths = result["coverage"]["paths"]
    assert (paths["total"], paths["passed"]) == (3, 1)
    assert [gap["name"] for gap in paths["gaps"]] == ["review", "proxy"]
    for gap in paths["gaps"]:
        assert gap["missing_behaviors"] == ["approve"]
        assert gap["missing_objects"] == []


def test_check_metric_sources_and_keep_offline_steps_out_of_compilation_counts(
    board: dict[str, Any], plan: DraftPlan,
) -> None:
    offline = {
        "name": "talk", "goal": "线下核对材料", "expected_outcome": "双方签字",
        "steps": [{"seq": 1, "name": "约谈"}, {"seq": 2, "name": "签字"}],
    }
    board["processes"].append(offline)
    board["processes"][0]["metrics"][0]["source_objects"] = ["archive", "leave", "archive"]
    result = compile_draft(board, plan)
    assert not result["diagnostics"]
    assert not result["coverage"]["compile_ready"]
    paths = result["coverage"]["paths"]
    assert (paths["total"], paths["passed"]) == (2, 0)
    assert [gap["kind"] for gap in paths["gaps"]] == ["processes", "scenarios"]
    assert all(gap["missing_objects"] == ["archive"] for gap in paths["gaps"])


@pytest.mark.parametrize(
    ("text", "ready"),
    [
        ("待定", False),
        ("金额超过阈值时须复核", False),
        ("大额订单须由 2 人审批", False),
        ("大额订单指金额超过五万元，须由 2 人审批", True),
        ("大额交易指超过 200 美元的交易", True),
        ("金额超过阈值时须复核，阈值为 5000 元", True),
        ("状态为待确认时禁止重复提交", True),
        ("交接记录不能为空", True),
    ],
)
def test_rules_and_constraints_require_resolved_criteria(
    board: dict[str, Any], text: str, ready: bool,
) -> None:
    board["behaviors"][0]["constraints"] = [text]
    board["rules"][1]["statement"] = text
    result = evaluate_gates(board)
    assert result["ready"] is ready
    if not ready:
        fields = set()
        for gate in result["gates"]:
            for issue in gate["blocking"]:
                fields.add((issue["kind"], issue["field"]))
        assert fields == {("rules", "statement"), ("behaviors", "constraints")}
