"""流程和场景的列表决定按业务字段、明确的子项身份及执行顺序核对。"""

import json
from copy import deepcopy
from typing import Any

import pytest

from ontology.exploration.answer_gates import answered_question_issue
from ontology.exploration.canvas import normalize_canvas
from ontology.exploration.gates import evaluate_gates


@pytest.fixture
def paths() -> dict[str, Any]:
    first = {"seq": 10, "name": "登记", "actor": "clerk"}
    second = {"seq": 20, "name": "复核", "behavior": "review", "outputs": ["结论"]}
    metric = {"name": "volume", "formula": "统计当日单量", "source_objects": ["order"]}
    process = {
        "name": "review", "steps": [second, first],
        "branches": [{"from_step": 20, "condition": "撤销"}],
        "metrics": [metric, {"name": "duration", "formula": "结束减开始"}],
    }
    scenario = {
        "name": "review", "steps": ["填表", "复核"],
        "branches": ["异常退回", {"from_step": 2, "to_step": 1, "condition": "补件"}],
        "metrics": [metric, "抽样复查"],
    }
    return {"processes": [process], "scenarios": [scenario]}


def _question(kind: str, field: str, answer: list[Any]) -> dict[str, Any]:
    target = {"name": "review", "kind": kind, "field": field}
    return {
        "target": target, "question": "请确认列表", "answer": json.dumps(answer, ensure_ascii=False),
        "status": "resolved", "kind": "blocking",
    }


@pytest.mark.parametrize(
    ("kind", "field"),
    [
        ("processes", "steps"), ("processes", "branches"), ("processes", "metrics"),
        ("scenarios", "branches"), ("scenarios", "metrics"),
    ],
)
def test_omitted_defaults_and_generated_ids_are_accepted_without_mutating_canvas(
    paths: dict[str, Any], kind: str, field: str,
) -> None:
    board = normalize_canvas(paths)
    saved = deepcopy(board)
    answer = paths[kind][0][field]
    if field == "steps":
        answer.reverse()
    question = _question(kind, field, answer)
    assert answered_question_issue(board, question) is None
    assert board == saved
    gates = evaluate_gates(board, [question])["gates"]
    questions = next(gate for gate in gates if gate["key"] == "questions")
    assert not questions["blocking"] and not questions["advisory"]


@pytest.mark.parametrize(
    ("kind", "field", "index", "change"),
    [
        ("processes", "steps", 0, {"seq": 30}),
        ("processes", "steps", 0, {"behavior": "approve"}),
        ("processes", "steps", 0, {"outputs": []}),
        ("processes", "steps", 1, {"actor": "assistant"}),
        ("processes", "branches", 0, {"kind": "exception"}),
        ("processes", "metrics", 0, {"source_objects": []}),
        ("scenarios", "branches", 1, {"to_step": None}),
        ("scenarios", "branches", 1, {"condition": "驳回"}),
        ("scenarios", "metrics", 0, {"formula": "统计所有单量"}),
        ("scenarios", "metrics", 0, {"target": "每天 100 单"}),
        ("scenarios", "metrics", 0, {"unknown": "未定义字段"}),
    ],
)
def test_wrong_business_fields_remain_blocking(
    paths: dict[str, Any], kind: str, field: str, index: int, change: dict[str, Any],
) -> None:
    board = normalize_canvas(paths)
    answer = paths[kind][0][field]
    answer[index].update(change)
    question = _question(kind, field, answer)
    issue = answered_question_issue(board, question)
    assert issue and issue["code"] == "exploration_question_answer_unapplied"


def test_explicit_ids_follow_step_sequence_order(paths: dict[str, Any]) -> None:
    steps = paths["processes"][0]["steps"]
    steps[0]["id"] = 15
    board = normalize_canvas(paths)
    steps.reverse()
    steps[0]["id"] = 16
    assert answered_question_issue(board, _question("processes", "steps", steps)) is None
    steps[0]["id"] = 15
    assert answered_question_issue(board, _question("processes", "steps", steps))
    metric = paths["scenarios"][0]["metrics"]
    metric[0]["id"] = True
    assert answered_question_issue(board, _question("scenarios", "metrics", metric))


@pytest.mark.parametrize(
    ("kind", "field"),
    [
        ("processes", "metrics"), ("scenarios", "metrics"),
        ("scenarios", "branches"), ("scenarios", "steps"),
    ],
)
def test_non_step_lists_keep_length_and_order(
    paths: dict[str, Any], kind: str, field: str,
) -> None:
    board = normalize_canvas(paths)
    rows = paths[kind][0][field]
    for answer in (rows[::-1], rows[:1], [], [*rows, rows[-1]]):
        issue = answered_question_issue(board, _question(kind, field, answer))
        assert issue and issue["code"] == "exploration_question_answer_unapplied"


def test_free_text_and_malformed_json_still_need_review(paths: dict[str, Any]) -> None:
    board = normalize_canvas(paths)
    question = _question("processes", "steps", [])
    for answer in ("登记之后复核", "[未完成"):
        question["answer"] = answer
        issue = answered_question_issue(board, question)
        assert issue and issue["code"] == "exploration_question_target_unverified"
