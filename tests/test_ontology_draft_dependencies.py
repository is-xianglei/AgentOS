"""审阅与部分应用按同一组结构依赖判断，常量及通知正文不参与选择。"""

import asyncio
import json
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.tool import ToolContext
from ontology.exploration import service, tools
from ontology.exploration.draft_dependencies import dependency_ids, missing_dependencies
from ontology.exploration.schemas import ExplorationDraftItem


@pytest.fixture
def draft() -> ExplorationDraftItem:
    create = {
        "type": "create_object",
        "target_object_type_id": "notice",
        "property_mappings": [{"source_type": "function", "source_value": "format"}],
    }
    link = {"type": "create_link", "link_type_id": "belongs"}
    update = {"type": "update_property", "value_source": "function", "value": "duration"}
    constant = {"value_source": "constant", "value": {"object_type_id": "业务常量"}}
    action = {
        "id": "approve",
        "object_type_id": "leave",
        "validation_function_id": "validate",
        "rules": [{"config": config} for config in (create, link, update, constant)],
    }
    sentinel = {
        "id": "overdue",
        "bindings": [{"object_type_id": "leave"}, {"object_type_id": "manager"}],
        "links": [{"link_type_id": "belongs"}],
        "action_ids": ["approve"],
        "action_parameters": {"approve": {"function_id": "业务参数"}},
        "pattern": {"stages": [{"object_type_id": "leave"}]},
    }
    snapshot = {"actions": [action], "sentinels": [sentinel]}
    created = [{"target_id": "approve"}, {"target_id": "overdue"}]
    return ExplorationDraftItem(
        id=uuid7(),
        context_id=uuid7(),
        version=1,
        document_id=uuid7(),
        status="pending",
        canvas_fingerprint="canvas",
        created_count=2,
        skipped_count=0,
        warning_count=0,
        conflict_count=0,
        target_version_id=None,
        stale=False,
        created_at=None,
        snapshot=snapshot,
        created_items=created,
    )


def test_review_projects_only_direct_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    draft: ExplorationDraftItem,
) -> None:
    monkeypatch.setattr(tools, "_read_review_context", AsyncMock())
    monkeypatch.setattr(service, "draft_detail", AsyncMock(return_value=draft))
    ctx = ToolContext(session_id=uuid7(), db=Mock(spec=AsyncSession))
    tool = tools.GetDraftDetailTool()
    result = asyncio.run(tool.run(tools.GetDraftDetailInput(draft_id=draft.id), ctx))
    action, sentinel = json.loads(result)["items"]
    assert action["dependency_ids"] == [
        "leave",
        "validate",
        "notice",
        "format",
        "belongs",
        "duration",
    ]
    assert set(sentinel["dependency_ids"]) == {"leave", "manager", "belongs", "approve"}
    assert len(sentinel["dependency_ids"]) == 4
    assert "业务参数" not in result and "业务常量" not in result
    assert "dependency_ids" not in draft.created_items[0]


def test_apply_checks_nested_fields_in_their_own_collection(draft: ExplorationDraftItem) -> None:
    merged = draft.snapshot
    # 同 ID 对象不能满足函数依赖，已存在的定义不必再选一次。
    merged["object_types"] = [{"id": name} for name in ("leave", "notice", "format")]
    merged["functions"] = [{"id": "validate"}, {"id": "duration"}]
    errors = missing_dependencies(merged, {"approve"})
    assert [(issue["id"], issue["field"]) for issue in errors] == [
        ("approve", "rules[0].config.property_mappings[0].source_value"),
        ("approve", "rules[1].config.link_type_id"),
    ]
    assert [issue["target_id"] for issue in errors] == ["format", "belongs"]
    assert all(issue["message"] for issue in errors)
    merged["functions"].append({"id": "format"})
    merged["link_types"] = [{"id": "belongs"}]
    assert missing_dependencies(merged, {"approve"}) == []


def test_sentinel_requires_bound_actions_objects_links_and_stages(
    draft: ExplorationDraftItem,
) -> None:
    merged = draft.snapshot
    merged["actions"] = []
    errors = missing_dependencies(merged, {"overdue"})
    assert {issue["field"] for issue in errors} == {
        "action_ids[0]",
        "bindings[0].object_type_id",
        "bindings[1].object_type_id",
        "links[0].link_type_id",
        "pattern.stages[0].object_type_id",
    }


def test_property_references_and_data_bindings_exclude_self_dependency() -> None:
    obj = {
        "id": "department",
        "properties": [
            {"reference_type": "department"},
            {"reference_type": "manager"},
            {"function_id": "count"},
            {"data_binding": {"mapping_id": "staff", "source_column": "name"}},
        ],
    }
    assert dependency_ids(obj) == ["manager", "count", "staff"]
    snapshot = {"object_types": [obj], "mappings": [{"id": "staff"}]}
    errors = missing_dependencies(snapshot, {"department"})
    assert [issue["field"] for issue in errors] == [
        "properties[1].reference_type",
        "properties[2].function_id",
    ]
