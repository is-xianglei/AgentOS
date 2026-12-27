"""业务工具说明与团队验收共用真实工具协议，不访问数据库和模型。"""

import json
from typing import Any
from uuid import uuid4

import pytest

from application.commands import CommandResult
from core.errors import AgentException
from harness.adapters.tools.builtin.application_runtime import (
    APPLICATION_PREVIEW_CONTEXT_TOOLS,
    APPLICATION_RUNTIME_CONTEXT_TOOLS,
    ApplicationRuntimeReadTool,
    ApplicationRuntimeRunActionTool,
    ApplicationUICommandTool,
)
from harness.adapters.tools.builtin.ontology import OntologyQueryTool, OntologyRunActionTool
from harness.domain.collaboration import Collaboration
from harness.domain.messages import ToolResult
from harness.domain.prompts.application import (
    render_application_development,
    render_application_runtime,
)
from harness.domain.prompts.team import TEAM_ACCEPTANCE, render_acceptance_request
from harness.domain.team_evidence import TeamEvidence
from skill.actions import load_builtin_skills

_APPLICATION_ACTION = ApplicationRuntimeRunActionTool.name
_ONTOLOGY_ACTION = OntologyRunActionTool.name
_PAGE_COMMAND = ApplicationUICommandTool.name


def _row(name: str, body: dict[str, Any] | str, *, error: bool = False) -> dict[str, Any]:
    text = body if isinstance(body, str) else json.dumps(body, ensure_ascii=False)
    result = ToolResult(str(uuid4()), name, {"target": "不转发的入参"}, text, error)
    return {"role": "tool", "content": result.to_content()}


def test_application_and_ontology_have_distinct_action_contracts() -> None:
    application = ApplicationRuntimeRunActionTool()
    ontology = OntologyRunActionTool()
    action_id, ontology_id = str(uuid4()), str(uuid4())
    request = {
        "ontology_id": ontology_id,
        "action_id": action_id,
        "client_request_id": str(uuid4()),
        "source_input_id": "input-2",
    }
    assert application.normalize_arguments(request) == {**request, "parameters": {}}
    with pytest.raises(AgentException):
        application.normalize_arguments({**request, "dry_run": True})
    assert application.policy.requires_approval and ontology.policy.requires_approval
    assert _APPLICATION_ACTION in {tool.name for tool in APPLICATION_RUNTIME_CONTEXT_TOOLS}
    assert _APPLICATION_ACTION not in {tool.name for tool in APPLICATION_PREVIEW_CONTEXT_TOOLS}

    generic = {"ontology_id": ontology_id, "action": action_id}
    assert ontology.normalize_arguments(generic)["dry_run"] is False
    assert ontology.normalize_arguments({**generic, "dry_run": True})["dry_run"] is True
    assert "dry_run=true" in ontology.to_spec().description
    assert "webhook" in ontology.to_spec().description
    assert "client_request_id" in application.to_spec().description
    assert "client_request_id" not in ontology.to_spec().input_schema["properties"]


def test_application_instructions_match_available_tools_and_receipts() -> None:
    runtime = render_application_runtime({})
    development = render_application_development({})
    assert _APPLICATION_ACTION in runtime and _APPLICATION_ACTION not in development
    skill, = load_builtin_skills(("application-development",))
    actions = skill.extra_files["rules/actions.md"]["content"]
    assert skill.name in development and skill.name not in runtime
    assert "api.actions.getStatus" in actions and "api.actions.getStatus" not in runtime
    for prompt in (runtime, development):
        assert "source_input_id" in prompt and "handled=false" in prompt
        assert "通用工具" in prompt and "快照" in prompt
    for status in ("pending", "executing", "success", "failed", "rejected"):
        assert status in runtime and status in actions and status in TEAM_ACCEPTANCE
    fields = ("changed_paths", "deleted_paths", "expected_edit_sequence", "build_id")
    for field in (*fields, "saved", "succeeded"):
        assert field in development
    for tool in ("Read", "Grep", "Glob", "Edit", "Write", "Bash", "application_save_draft"):
        assert tool in development
    assert "禁止执行业务动作" in development


@pytest.mark.parametrize("status", ["pending", "executing", "success", "failed", "rejected"])
def test_action_and_page_handling_are_independent(status: str) -> None:
    log_id = str(uuid4())
    page = CommandResult(page_instance_id=uuid4(), state_version=7, handled=False, error="页面细节")
    action = {"log_id": log_id, "status": status, "message": "业务细节"}
    rows = [_row(_APPLICATION_ACTION, action), _row(_PAGE_COMMAND, page.model_dump_json())]
    evidence = TeamEvidence.from_rows(rows)
    receipts = [json.loads(line) for line in evidence.operations]
    assert receipts[0] == {"tool": _APPLICATION_ACTION, "log_id": log_id, "status": status}
    assert receipts[1] == {
        "tool": _PAGE_COMMAND,
        "page_instance_id": str(page.page_instance_id),
        "state_version": 7,
        "handled": False,
    }
    state = Collaboration(team_name="业务", phase="integrating", note="", members=())
    prompt = render_acceptance_request(state, {}, "请核实", "\n".join(evidence.operations))
    assert log_id in prompt and '"handled": false' in prompt
    assert "细节" not in prompt and "不转发的入参" not in prompt


@pytest.mark.parametrize("status", ["failed", "pending", "validated"])
def test_planned_effects_are_not_delivery_evidence(status: str) -> None:
    log_id = str(uuid4())
    action = {
        "log_id": log_id,
        "status": status,
        "effects": [{"type": "webhook", "body": "计划内容"}],
        "validation_errors": ["校验详情"],
    }
    evidence = TeamEvidence.from_rows([_row(_ONTOLOGY_ACTION, action)])
    assert json.loads(evidence.operations[0]) == {
        "tool": _ONTOLOGY_ACTION,
        "status": status,
        "log_id": log_id,
    }


def test_action_success_preserves_unfinished_external_effects_without_business_data() -> None:
    action = {
        "log_id": str(uuid4()),
        "status": "success",
        "effects": [
            {"type": "notification", "status": "delivered", "recipient": "收件方"},
            {"type": "webhook", "status": "pending", "body": "内容"},
            {"type": "webhook", "status": "pending", "url": "地址"},
        ],
    }
    evidence = TeamEvidence.from_rows([_row(_ONTOLOGY_ACTION, action)])
    assert json.loads(evidence.operations[0]) == {
        "tool": _ONTOLOGY_ACTION,
        "status": "success",
        "log_id": action["log_id"],
        "effects": {"notification": {"delivered": 1}, "webhook": {"pending": 2}},
    }


@pytest.mark.parametrize(
    ("name", "body"),
    [
        (_APPLICATION_ACTION, "不是 JSON"),
        (_APPLICATION_ACTION, {"status": "success"}),
        (_APPLICATION_ACTION, {"log_id": str(uuid4()), "status": "自定义文字"}),
        (_APPLICATION_ACTION, '{"log_id":"%s","status":"failed","status":"success"}' % uuid4()),
        (_PAGE_COMMAND, {"page_instance_id": str(uuid4()), "state_version": 1, "handled": "true"}),
        (_ONTOLOGY_ACTION, {"log_id": str(uuid4()), "status": "success", "effects": [{}]}),
    ],
)
def test_ambiguous_receipts_cannot_prove_success(name: str, body: dict[str, Any] | str) -> None:
    rows = [_row(name, body), _row(name, {"log_id": str(uuid4()), "status": "success"}, error=True)]
    evidence = TeamEvidence.from_rows(rows)
    assert [json.loads(line) for line in evidence.operations] == [
        {"tool": name, "status": "unknown"},
        {"tool": name, "status": "tool_error"},
    ]


def test_query_evidence_separates_returned_rows_total_and_metric_count() -> None:
    ontology = OntologyQueryTool().to_spec()
    application = ApplicationRuntimeReadTool().to_spec()
    assert "不能翻页" in ontology.description
    assert "page" not in ontology.input_schema["properties"]
    assert "objects.aggregate" in application.description
    items = [{"id": "实例甲"}, {"id": "实例乙"}]
    page = {"items": items, "total": 42}
    aggregate = {"metrics": [{"operation": "sum", "field": "业务字段", "value": 125}]}
    rows = [
        _row(ontology.name, page),
        _row(ontology.name, {"id": "实例甲", "links": items, "links_truncated": True}),
        _row(application.name, {**page, "page": 2, "page_size": 2}),
        _row(application.name, {"id": "实例甲", "fields": {"金额": 1200}}),
        _row(application.name, aggregate),
    ]
    evidence = TeamEvidence.from_rows(rows)
    assert [json.loads(line) for line in evidence.operations] == [
        {"tool": ontology.name, "total": 42, "returned": 2},
        {"tool": ontology.name, "result": "detail", "links_truncated": True},
        {"tool": application.name, "total": 42, "returned": 2, "page": 2, "page_size": 2},
        {"tool": application.name, "result": "detail"},
        {"tool": application.name, "metric_count": 1},
    ]
