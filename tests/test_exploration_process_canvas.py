"""流程与场景共用指标、分支和图示，旧画布继续按原始内容识别版本。"""

from typing import Any
from uuid import uuid4

import pytest

from core.errors import AgentException
from ontology.exploration import canvas, diagrams, flow_analysis, tools
from ontology.exploration.schemas import ExplorationState
from ontology.exploration.service import _render_document


@pytest.fixture
def registration() -> dict[str, Any]:
    metric = {
        "name": "duration",
        "display_name": "登记时长",
        "formula": "完成时间减提交时间",
        "source_objects": ["account"],
        "target": "5 分钟内",
        "description": "工作时间内办理",
    }
    process = {
        "name": "signup",
        "display_name": "用户登记",
        "goal": "建立用户账户",
        "trigger": "提交申请",
        "steps": [
            {"seq": 20, "name": "开户"},
            {"seq": 10, "name": "核验", "description": "核对身份"},
        ],
        "branches": [
            {"from_step": "核验", "to_step": None, "kind": "exception", "condition": "证件过期"},
        ],
        "metrics": [metric],
        "expected_outcome": "新账户可登录",
    }
    scenario = {
        "name": "mobile",
        "process_ref": "signup",
        "steps": ["扫码", "授权"],
        "branches": [{"from_step": 2, "to_step": 1, "condition": "重新扫码"}],
        "metrics": [metric],
    }
    return {"processes": [process], "scenarios": [scenario]}


def test_tool_schema_and_patch_roundtrip(registration: dict[str, Any]) -> None:
    tool = tools.UpsertElementsTool()
    schema = tool.parameters["$defs"]
    process = schema["ProcessElementPatch"]["properties"]
    assert {"trigger", "goal", "expected_outcome"} <= process.keys()
    assert "description" in schema["ProcessStepPatch"]["properties"]
    assert {"display_name", "target", "description"} <= schema["MetricPatch"]["properties"].keys()
    assert "_delete" in schema["ScenarioBranchPatch"]["properties"]

    board = canvas.empty_canvas()
    for kind, elements in registration.items():
        arguments = tool.normalize_arguments({"kind": kind, "elements": elements})
        board = canvas.merge_elements(board, kind, arguments["elements"])
        assert board == canvas.merge_elements(board, kind, elements)
    assert board == canvas.normalize_canvas(registration, revision=2)
    assert board["processes"][0]["steps"][1]["id"] == 2
    update = [{"id": 1, "steps": [{"id": 2, "description": "核对证件"}]}]
    changed = canvas.merge_elements(board, "processes", update)
    step = changed["processes"][0]["steps"][1]
    assert step["name"] == "核验" and step["description"] == "核对证件"
    assert canvas.canvas_fingerprint(board) != canvas.canvas_fingerprint(changed)


def test_scenario_subitems_merge_delete_and_project(registration: dict[str, Any]) -> None:
    patch = {
        "id": 1,
        "branches": [{"id": 1, "to_step": None, "condition": "放弃申请"}],
        "metrics": [{"name": "duration", "target": "3 分钟内"}],
    }
    tools.UpsertElementsInput(kind="scenarios", elements=[patch])
    changed = canvas.merge_elements(registration, "scenarios", [patch])
    assert changed["scenarios"][0]["branches"] == [
        {"id": 1, "from_step": 2, "to_step": None, "condition": "放弃申请"}
    ]
    page = canvas.project_elements(changed, "scenarios", nested_field="metrics")
    assert page["total"] == 1
    assert page["items"][0]["target"] == "3 分钟内"
    assert page["items"][0]["source_objects"] == ["account"]
    assert changed["processes"][0]["metrics"][0]["target"] == "5 分钟内"

    delete = [{"id": 1, "branches": [{"id": 1, "_delete": True}], "metrics": []}]
    tools.UpsertElementsInput(kind="scenarios", elements=delete)
    result = canvas.merge_elements(changed, "scenarios", delete)
    assert result["scenarios"][0]["branches"] == result["scenarios"][0]["metrics"] == []
    assert result["revision"] == 2


@pytest.mark.parametrize(
    ("kind", "source", "condition", "destination"),
    [
        ("processes", "核验", "证件过期", 20),
        ("scenarios", "2", "重新扫码", None),
    ],
)
def test_retarget_branch_by_natural_key_keeps_identity_and_replays(
    registration: dict[str, Any],
    kind: str,
    source: str,
    condition: str,
    destination: int | None,
) -> None:
    path = registration[kind][0]
    path["branches"][0]["id"] = 17
    branch = {"from_step": source, "to_step": destination, "condition": condition}
    patch = [{"id": "1", "branches": [branch]}]
    changed = canvas.merge_elements(registration, kind, patch)
    assert changed[kind][0]["branches"] == [{**path["branches"][0], "to_step": destination}]
    assert changed["revision"] == 1
    assert canvas.merge_elements(changed, kind, patch) == changed
    remove = [{"id": 1, "branches": [{"id": "17", "_delete": True}]}]
    assert canvas.merge_elements(changed, kind, remove)[kind][0]["branches"] == []


def test_step_patch_normalizes_sequence_before_matching_and_preserves_explicit_null(
    registration: dict[str, Any],
) -> None:
    step = {"seq": "10", "name": "核验", "description": None}
    patch = [{"id": "1", "steps": [step], "trigger": None}]
    changed = canvas.merge_elements(registration, "processes", patch)
    process = changed["processes"][0]
    assert "trigger" not in process and "goal" in process
    assert len(process["steps"]) == 2
    updated = process["steps"][1]
    assert updated["id"] == 2 and updated["seq"] == 10 and "description" not in updated
    assert canvas.merge_elements(changed, "processes", patch) == changed


@pytest.mark.parametrize("kind", ["processes", "scenarios"])
@pytest.mark.parametrize("split", [False, True])
def test_conflicting_branch_updates_cannot_overwrite_each_other_in_one_batch(
    kind: str, split: bool,
) -> None:
    first = {"from_step": 1, "condition": "通过", "to_step": 2}
    second = {"from_step": 1, "condition": "通 过", "to_step": None}
    if split:
        patches = [{"name": "apply", "branches": [item]} for item in (first, second)]
    else:
        patches = [{"name": "apply", "branches": [first, second]}]
    with pytest.raises(AgentException, match="重复分支条件"):
        canvas.merge_elements({}, kind, patches)


def test_ambiguous_existing_branches_require_the_id_to_repair() -> None:
    first = {"from_step": 1, "condition": "通过", "to_step": 2}
    second = {**first, "to_step": None}
    board = {"scenarios": [{"name": "apply", "branches": [first, second]}]}
    patch = [{"name": "apply", "branches": [first]}]
    with pytest.raises(AgentException, match="子项 ID"):
        canvas.merge_elements(board, "scenarios", patch)
    repair = [{"name": "apply", "branches": [{"id": 2, "condition": "拒绝"}]}]
    changed = canvas.merge_elements(board, "scenarios", repair)
    branches = changed["scenarios"][0]["branches"]
    assert branches == [{**first, "id": 1}, {**second, "id": 2, "condition": "拒绝"}]


def test_legacy_text_and_optional_fields_keep_document_fingerprint() -> None:
    raw = {
        "processes": [
            {
                "name": "signup",
                "steps": [{"seq": 1, "name": "登记"}],
                "metrics": [{"name": "duration"}],
            },
        ],
        "scenarios": [
            {"name": "mobile", "steps": ["扫码"], "branches": ["失败后返回"], "metrics": ["耗时"]},
        ],
    }
    # 增加流程字段、场景结构化分支与度量之前保存的指纹。
    assert canvas.canvas_fingerprint(raw) == (
        "582b011137d15b82e9cde49592662110dbab520ce77de4733f9d541284f32cc9"
    )
    patch = [{"id": 1, "metrics": [{"name": "duration", "formula": "结束时间减开始时间"}]}]
    changed = canvas.merge_elements(raw, "scenarios", patch)
    page = canvas.project_elements(changed, "scenarios", nested_field="metrics")
    assert page["total"] == 2
    assert page["items"][0]["text"] == "耗时"
    assert page["items"][1]["id"] == 1
    assert changed == canvas.merge_elements(changed, "scenarios", changed["scenarios"])
    replacement = [{"id": 1, "branches": ["超时取消"]}]
    replaced = canvas.merge_elements(changed, "scenarios", replacement)
    assert replaced["scenarios"][0]["branches"] == ["超时取消"]


def test_scenario_patch_errors_point_to_user_fields() -> None:
    invalid = [{"branches": [{"from_step": 0}], "metrics": [{"unexpected": "坏字段"}]}]
    with pytest.raises(AgentException) as exc:
        tools.UpsertElementsInput(kind="scenarios", elements=invalid)
    details = exc.value.details
    assert details["error_count"] == 2
    branch, metric = details["errors"]
    assert branch["path"] == "elements[0].branches[0].from_step"
    assert metric["path"] == "elements[0].metrics[0].unexpected"
    assert "target" in metric["allowed_fields"]
    with pytest.raises(AgentException, match="condition"):
        canvas.normalize_canvas({"scenarios": [{"name": "x", "branches": [{"from_step": 1}]}]})


def test_process_and_scenario_diagrams_follow_different_step_keys(
    registration: dict[str, Any],
) -> None:
    flow = diagrams.render(registration, "flow")
    assert "建立用户账户 · 提交申请" in flow
    assert flow.index("10. 核验") < flow.index("20. 开户")
    assert "S1 --> S2" in flow
    assert 'S1 -->|"异常 · 证件过期"| SE' in flow
    assert "新账户可登录" in flow
    sequence = diagrams.render(registration, "sequence", "用户登记")
    assert sequence.index("10. 核验") < sequence.index("20. 开户")
    assert 'S2 -->|"重新扫码"| S1' in diagrams.render(registration, "flow", "mobile")
    assert registration["processes"][0]["steps"][0]["seq"] == 20


def test_branch_resolution_rejects_ambiguity_and_dangling_references(
    registration: dict[str, Any],
) -> None:
    process = registration["processes"][0]
    process["steps"].insert(0, {"name": "核验"})
    positions = canvas.process_step_index(process)
    assert positions[10] == positions["10"] == 1 and positions[20] == 2
    assert "核验" not in positions
    with pytest.raises(AgentException, match="无法唯一定位"):
        diagrams.render(registration, "flow")
    process["branches"][0]["from_step"] = 10
    process["branches"][0]["to_step"] = 30
    with pytest.raises(AgentException, match="无法唯一定位"):
        diagrams.render(registration, "flow")
    registration["scenarios"][0]["name"] = "signup"
    with pytest.raises(AgentException, match="多个流程或场景"):
        diagrams.render(registration, "flow", "signup")


def test_branch_analysis_checks_endpoints_conditions_and_reachability() -> None:
    scenario = {
        "steps": ["登记", "复核", "通过"],
        "branches": [
            {"from_step": 1, "to_step": 3, "condition": "已认证"},
            {"from_step": 1, "to_step": None, "condition": "未认证"},
        ],
    }
    assert flow_analysis.flow_issues(scenario, is_process=False) == ["以下步骤从起点不可达：2"]
    scenario["branches"][0]["to_step"] = 2
    assert not flow_analysis.flow_issues(scenario, is_process=False)
    review_branches = [
        {"from_step": 3, "to_step": 2, "condition": "退回"},
        {"from_step": 3, "to_step": 3, "condition": "等待"},
    ]
    scenario["branches"].extend(review_branches)
    issues = flow_analysis.flow_issues(scenario, is_process=False)
    assert issues == ["以下步骤没有通往结束节点的路径：2、3"]
    scenario["branches"][-1]["to_step"] = None
    assert not flow_analysis.flow_issues(scenario, is_process=False)


def test_process_graph_uses_same_resolved_edges_as_diagrams(registration: dict[str, Any]) -> None:
    process = registration["processes"][0]
    process["branches"].append({"from_step": "10", "to_step": 20, "condition": "证件有效"})
    assert not flow_analysis.flow_issues(process, is_process=True)
    graph = diagrams.render(registration, "flow")
    assert 'S1 -->|"证件有效"| S2' in graph
    assert "S1 --> S2" not in graph
    process["branches"][1]["condition"] = "证件 过期"
    issues = flow_analysis.flow_issues(process, is_process=True)
    assert len(issues) == 1 and "重复分支条件" in issues[0]
    for kind in ("flow", "sequence"):
        with pytest.raises(AgentException, match="重复分支条件"):
            diagrams.render(registration, kind, "signup")
    process["branches"][1]["condition"] = " "
    assert "缺少条件" in flow_analysis.flow_issues(process, is_process=True)[0]


@pytest.mark.parametrize("step", [{"id": 2, "name": "验明身份"}, {"id": 2, "_delete": True}])
def test_step_changes_do_not_rebind_existing_branch_by_position(
    registration: dict[str, Any], step: dict[str, Any],
) -> None:
    patch = [{"id": 1, "steps": [step]}]
    changed = canvas.merge_elements(registration, "processes", patch)
    process = changed["processes"][0]
    issues = flow_analysis.flow_issues(process, is_process=True)
    assert len(issues) == 1 and "核验" in issues[0] and "from_step" in issues[0]
    with pytest.raises(AgentException, match="无法唯一定位"):
        diagrams.render(changed, "flow", "signup")


@pytest.mark.parametrize("kind", ["flow", "sequence"])
def test_inherit_process_requires_no_independent_scenario_branch(
    registration: dict[str, Any], kind: str,
) -> None:
    scenario = registration["scenarios"][0]
    scenario["steps"] = []
    assert "先明确此场景的步骤" in flow_analysis.flow_issues(scenario, is_process=False)[0]
    with pytest.raises(AgentException, match="先明确此场景的步骤"):
        diagrams.render(registration, kind, "mobile")
    scenario["branches"] = ["拒绝后重新提交"]
    with pytest.raises(AgentException, match="文本分支"):
        diagrams.render(registration, kind, "mobile")
    scenario["branches"] = []
    inherited = diagrams.render(registration, kind, "mobile")
    assert inherited == diagrams.render(registration, kind, "signup")
    assert "10. 核验" in inherited and "证件过期" in inherited
    scenario["process_ref"] = "removed"
    with pytest.raises(AgentException, match="引用的流程「removed」不存在"):
        diagrams.render(registration, kind, "mobile")


def test_text_branches_keep_legacy_content_without_guessing_edges(
    registration: dict[str, Any],
) -> None:
    scenario = registration["scenarios"][0]
    scenario["branches"] = ["否则退回"]
    assert not flow_analysis.flow_issues(scenario, is_process=False)
    with pytest.raises(AgentException, match="文本分支"):
        diagrams.render(registration, "flow", "mobile")
    scenario["branches"] = []
    scenario["steps"] = ["是否同意授权？", "办理"]
    assert "S1 --> S2" in diagrams.render(registration, "flow", "mobile")


def test_sequence_renders_confirmed_bindings_and_keeps_unbound_notes(
    registration: dict[str, Any],
) -> None:
    registration["actors"] = [{"name": "account", "display_name": "经办人"}]
    registration["objects"] = [{"name": "account", "display_name": "账户"}]
    registration["behaviors"] = [
        {
            "name": "open",
            "display_name": "开通",
            "actor": "account",
            "object": "account",
            "trigger": "核验成功",
            "outcome": "状态已更新;已通知",
        }
    ]
    registration["processes"][0]["steps"][0]["behavior"] = "open"
    registration["scenarios"][0]["behaviors"] = ["open"]
    for name in ("signup", "mobile"):
        sequence = diagrams.render(registration, "sequence", name)
        assert "participant P1 as 经办人" in sequence
        assert "participant P2 as 账户" in sequence
        assert "P1->>P2:" in sequence and "开通（核验成功）" in sequence
        assert "P2-->>P1: 状态已更新；已通知" in sequence
    assert "Note over P1: 10. 核验" in diagrams.render(registration, "sequence", "signup")
    registration["objects"] = []
    assert "->>" not in diagrams.render(registration, "sequence", "mobile")


def test_document_keeps_structured_and_text_branches_and_metrics(
    registration: dict[str, Any],
) -> None:
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="开户", version_id=uuid4(), version_number="0.1",
    )
    scenario = registration["scenarios"][0]
    scenario["branches"].append("超时退回")
    scenario["metrics"].append("单量")
    scenario["expected_outcome"] = "可扫码登录"
    registration["processes"][0]["steps"][1]["description"] = "核对身份 | 检查证件"
    document = _render_document(state, registration, [], {}, title="移动开户", forced=True)
    assert document.index("| 10 | 核验") < document.index("| 20 | 开户")
    assert "核对身份 \\| 检查证件" in document
    assert "目标：建立用户账户" in document and "触发：提交申请" in document
    assert "核验 → 流程结束（异常，证件过期）" in document
    assert document.count("登记时长（duration）") == 2
    assert document.count("来源对象：account") == 2
    assert document.count("目标值：5 分钟内") == 2
    assert document.count("说明：工作时间内办理") == 2
    acceptance = document.split("## 8. 场景与验收")[1]
    assert "所属流程：signup" in acceptance
    assert "2 → 1（重新扫码）" in acceptance and "超时退回" in acceptance
    assert "单量" in acceptance and "预期结果：可扫码登录" in acceptance
    assert "from_step" not in document and "None" not in document


def test_document_inherits_confirmed_parent_only(registration: dict[str, Any]) -> None:
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="开户", version_id=uuid4(), version_number="0.1",
    )
    registration["scenarios"] = [
        {"name": "mobile", "process_ref": "signup"},
        {"name": "desk", "process_ref": "signup", "expected_outcome": "打印凭证"},
        {"name": "pending", "process_ref": "missing"},
    ]
    document = _render_document(state, registration, [], {}, title="开户", forced=True)
    acceptance = document.split("## 8. 场景与验收")[1]
    assert acceptance.count("沿用所属流程的步骤和分支") == 2
    assert acceptance.count("预期结果（沿用流程）：新账户可登录") == 1
    assert "预期结果：打印凭证" in acceptance
    assert "沿用" not in acceptance.split("### pending")[1]
