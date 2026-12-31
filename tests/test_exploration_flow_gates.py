"""校验流程与场景从画布进入文档及草稿之前的阻塞项和建议项。"""

from typing import Any

import pytest

from ontology.exploration.gates import evaluate_gates


@pytest.fixture
def board() -> dict[str, Any]:
    key = {"name": "code", "display_name": "申请编号", "type_hint": "string"}
    form = {"name": "form", "key_attribute": "code", "attributes": [key]}
    actors = [{"name": "staff", "kind": "role"}, {"name": "manager", "kind": "role"}]
    submit = {"name": "submit", "actor": "staff", "object": "form"}
    review = {"name": "review", "actor": "manager", "object": "form"}
    metric = {"name": "duration", "formula": "办结时间减提交时间", "source_objects": ["form"]}
    process = {
        "name": "approval", "goal": "审批申请", "expected_outcome": "记录审批意见",
        "steps": [
            {"name": "审核", "seq": 20, "actor": "manager", "behavior": "review"},
            {"name": "提交", "seq": 10, "actor": "staff", "behavior": "submit"},
        ],
        "metrics": [metric],
    }
    scenario = {
        "name": "leave", "goal": "审批整日请假", "process_ref": "approval",
        "metrics": [{**metric, "name": "leave_duration"}],
    }
    return {
        "objects": [form], "actors": actors, "behaviors": [submit, review],
        "processes": [process], "scenarios": [scenario],
    }


def _issues(board: dict[str, Any], key: str, *, advisory: bool = False) -> list[dict[str, Any]]:
    report = evaluate_gates(board)
    gate = next(item for item in report["gates"] if item["key"] == key)
    if advisory:
        return gate["advisory"]
    assert not report["ready"] and not gate["passed"]
    return gate["blocking"]


def test_empty_scenario_identifies_all_missing_acceptance_fields(board: dict[str, Any]) -> None:
    board["scenarios"] = [{"name": "shell"}]
    issues = _issues(board, "coverage")
    assert {item["field"] for item in issues} == {
        "steps", "goal", "expected_outcome", "actors", "objects", "behaviors",
    }
    assert all(item["name"] == "shell" for item in issues)


def test_scenario_inherits_path_and_outcome_only_from_an_existing_process(
    board: dict[str, Any],
) -> None:
    scenario = board["scenarios"][0]
    assert evaluate_gates(board)["ready"]
    scenario["goal"] = ""
    assert [item["field"] for item in _issues(board, "coverage")] == ["goal"]
    scenario.update(goal="审批整日请假", process_ref="removed")
    issues = _issues(board, "coverage")
    assert any(i["field"] == "process_ref" and "removed" in i["message"] for i in issues)
    scenario.update(process_ref="approval", steps=["提交", "审批"])
    assert {i["field"] for i in _issues(board, "coverage")} == {
        "expected_outcome", "actors", "objects", "behaviors",
    }


def test_old_behavior_checklist_stays_usable_and_requires_real_behavior(
    board: dict[str, Any],
) -> None:
    board["processes"] = []
    board["scenarios"] = [{"name": "legacy", "behaviors": ["submit", "review"]}]
    assert evaluate_gates(board)["ready"]
    warnings = _issues(board, "coverage", advisory=True)
    assert {item["field"] for item in warnings} == {"goal", "expected_outcome"}
    board["scenarios"][0]["behaviors"] = ["unknown"]
    assert _issues(board, "coverage")[0]["code"] == "exploration_coverage_behavior_missing"


@pytest.mark.parametrize(
    ("owner", "code"), [("unknown", "actor_missing"), ("staff", "actor_mismatch")],
)
def test_step_actor_must_exist_and_match_its_action(
    board: dict[str, Any], owner: str, code: str,
) -> None:
    board["processes"][0]["steps"][0]["actor"] = owner
    problem, = _issues(board, "processes")
    assert problem["code"] == f"exploration_process_{code}"
    assert problem["field"] == "steps" and problem["name"] == "approval"
    if owner == "staff":
        assert problem["target_name"] == "review"


def test_inherited_scenario_still_validates_declared_actors_and_sources(
    board: dict[str, Any],
) -> None:
    board["scenarios"][0]["actors"] = ["unknown"]
    for kind in ("processes", "scenarios"):
        board[kind][0]["metrics"][0]["source_objects"] = ["unknown"]
    assert {item["code"] for item in _issues(board, "coverage")} == {
        "exploration_coverage_actor_missing", "exploration_scenario_metric_source_missing",
    }
    problem, = _issues(board, "processes")
    assert problem["code"] == "exploration_process_metric_source_missing"


@pytest.mark.parametrize(
    "formula", ["", "  ", "待定", "（待确认）", "口径：待补充。", " tBd ", "TODO", "尽快完成履约"],
)
def test_placeholder_does_not_count_as_a_metric_formula(
    board: dict[str, Any], formula: str,
) -> None:
    for kind in ("processes", "scenarios"):
        board[kind][0]["metrics"][0].update(formula=formula, target="一天内")
    for gate, kind in (("processes", "process"), ("coverage", "scenario")):
        issue, = _issues(board, gate)
        assert issue["code"] == f"exploration_{kind}_metric_formula_missing"
        assert issue["field"] == "metrics" and "duration" in issue["message"]


@pytest.mark.parametrize("formula", ["金额合计", "待确认订单数", "通过单量 / 申请单量", "count(code)"])
def test_formula_can_be_a_named_measure_or_expression(
    board: dict[str, Any], formula: str,
) -> None:
    board["processes"][0]["metrics"][0]["formula"] = formula
    board["scenarios"][0]["metrics"][0]["formula"] = formula
    assert evaluate_gates(board)["ready"]


@pytest.mark.parametrize(
    ("kind", "gate", "first", "last"),
    [("processes", "processes", 10, 20), ("scenarios", "coverage", 1, 2)],
)
def test_branch_graph_must_reach_each_step_and_an_exit(
    board: dict[str, Any], kind: str, gate: str, first: int, last: int,
) -> None:
    path = board[kind][0]
    if kind == "scenarios":
        path.update(
            steps=["提交", "审核"], actors=["staff", "manager"], objects=["form"],
            behaviors=["submit", "review"], expected_outcome="审批完成",
        )
    path["branches"] = [
        {"from_step": first, "to_step": None, "condition": "已撤销"},
        {"from_step": first, "to_step": first, "condition": "待补件"},
    ]
    unreachable, = _issues(board, gate)
    assert unreachable["field"] == "branches" and "不可达" in unreachable["message"]
    path["branches"] = [
        {"from_step": last, "to_step": first, "condition": "重新申请"},
        {"from_step": last, "to_step": last, "condition": "再次审核"},
    ]
    trapped, = _issues(board, gate)
    assert trapped["field"] == "branches" and "没有通往结束节点" in trapped["message"]
    path["branches"][1].update(to_step=None, condition="通过")
    assert evaluate_gates(board)["ready"]


def test_missing_exception_path_is_an_advisory_only(board: dict[str, Any]) -> None:
    board["scenarios"] = []
    assert evaluate_gates(board)["ready"]
    code = "exploration_process_exception_missing"
    assert code in {item["code"] for item in _issues(board, "processes", advisory=True)}
    branch = {"from_step": "审核", "to_step": None, "condition": "撤销", "kind": "exception"}
    board["processes"][0]["branches"] = [branch]
    assert evaluate_gates(board)["ready"]
    assert code not in {item["code"] for item in _issues(board, "processes", advisory=True)}
