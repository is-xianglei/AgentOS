"""本体纯逻辑的单元测试：表达式求值、快照哈希与时间戳、导入时重发 ID、确定性键、影响分析、数据集行差异、本体网络同名桥接。"""

import uuid
from datetime import UTC, datetime

import pytest

from core.errors import AgentException
from dataset.rows import diff_rows, infer_type, row_pk
from ontology import snapshot as snap
from ontology.expression import ExpressionError, evaluate, evaluate_bool
from ontology.gates import mapping_binding_mode, mapping_views, resolve_mapping_target
from ontology.impact import diff_snapshots, impact_hash
from ontology.sentinels import InstanceView, render_parameters
from ontology.service import next_draft_number, next_release_number
from ontology_runtime import network
from ontology_runtime.action_engine import notification_errors
from ontology_runtime.conflicts import is_lake_source, redact, safe_source
from ontology_runtime.evaluation import aggregate_metric, filter_by_condition, threshold_holds

NOW = datetime(2026, 11, 30, 8, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("source", "scope", "expected"),
    [
        ("s.temp > 80 && s.ok", {"s": {"temp": 90, "ok": True}}, True),
        ("s.temp * 1.8 + 32", {"s": {"temp": 100}}, 212),
        ("temperature >= 10 or not flag", {"": {"temperature": 5, "flag": False}}, True),
        ("s.name == 'Pump'", {"s": {"name": "Pump"}}, True),
        ("s.code == 7", {"s": {"code": "7"}}, True),
        ("minutes_since(s.at)", {"s": {"at": "2026-11-30T07:30:00Z"}}, 30),
        ("sum(objects.price)", {"objects": [{"price": 2}, {"price": 3.5}]}, 5.5),
        ("count(objects)", {"objects": [{}, {}, {}]}, 3),
        ("if(s.x > 1, 'big', 'small')", {"s": {"x": 2}}, "big"),
        ("s.missing > 1", {"s": {}}, False),
    ],
)
def test_expression_evaluates_like_the_frontend(source: str, scope: dict, expected: object) -> None:
    assert evaluate(source, scope, NOW) == expected


def test_expression_errors_are_contained() -> None:
    with pytest.raises(ExpressionError):
        evaluate("__import__('os')", {}, NOW)
    with pytest.raises(ExpressionError):
        evaluate("1 / 0", {}, NOW)
    assert evaluate_bool("s.x >", {"s": {"x": 1}}, NOW) is False
    assert evaluate_bool(None, {}, NOW) is True


def _element(name: str, **fields: object) -> dict:
    return {"id": str(uuid.uuid4()), "name": name, "display_name": name, **fields}


def test_hash_ignores_display_fields_and_runtime_keys() -> None:
    object_type = _element("device", primary_key="id", properties=[{"id": "p1", "name": "id"}])
    mapping = {"id": str(uuid.uuid4()), "field_mapping": {"id": "id"}}
    base = {"object_types": [object_type], "mappings": [mapping]}
    moved = {
        "object_types": [{**object_type, "updated_at": "2026-01-01", "position_x": 9}],
        "mappings": [{**mapping, "field_mapping": {"id": "id", "__applied_dataset_version_id__": "3"}}],
    }
    assert snap.snapshot_hash(base) == snap.snapshot_hash(moved)
    changed = {"object_types": [{**object_type, "display_name": "设备"}], "mappings": [mapping]}
    assert snap.snapshot_hash(base) != snap.snapshot_hash(changed)


def test_normalize_strips_applied_keys_of_object_and_link_mappings() -> None:
    """运行态回填的键不进快照：对象映射的数据集版本、关系映射按边/源/目标角色的版本、灌入错误。"""
    applied = {
        "__applied_dataset_version_id__": 3,
        "__applied_edge_version_id__": 4,
        "__applied_source_version_id__": 5,
        "__applied_target_version_id__": 6,
        "__last_apply_error__": "boom",
    }
    raw = {
        "mappings": [
            {"id": "m1", "field_mapping": {"id": "id", "__primary_key__": "id", **applied}}
        ],
        "link_mappings": [{"id": "l1", "field_mapping": {"qty": "qty", **applied}}],
    }
    normalized = snap.normalize_snapshot(raw)
    assert normalized["mappings"][0]["field_mapping"] == {"id": "id", "__primary_key__": "id"}
    assert normalized["link_mappings"][0]["field_mapping"] == {"qty": "qty"}
    assert raw["link_mappings"][0]["field_mapping"]["__applied_edge_version_id__"] == 4


def test_refresh_timestamps_only_touches_changed_elements() -> None:
    kept = _element("a", created_at="t0", updated_at="t1")
    edited = _element("b", created_at="t0", updated_at="t1")
    before = {"object_types": [kept, edited]}
    after = {"object_types": [dict(kept), {**edited, "display_name": "B"}, _element("c")]}
    refreshed = snap.refresh_timestamps(before, after, "now")["object_types"]
    assert [item["updated_at"] for item in refreshed] == ["t1", "now", "now"]
    assert refreshed[2]["created_at"] == "now"


def test_validate_snapshot_reports_bad_ids_and_property_names() -> None:
    errors = snap.validate_snapshot(
        {
            "object_types": [
                {"id": "ot_1", "name": "x", "properties": []},
                _element("y", properties=[{"id": "p", "name": "1bad"}, {"id": "p", "name": "ok"}]),
            ]
        }
    )
    messages = " ".join(item["message"] for item in errors)
    assert "UUID" in messages and "属性名" in messages and "重复" in messages


def test_regenerate_ids_rewrites_every_reference_and_layout() -> None:
    device = _element("device", primary_key="id", properties=[{"id": str(uuid.uuid4()), "name": "id"}])
    action = _element("act", object_type_id=device["id"])
    sentinel = _element("s", bindings=[{"alias": "d", "object_type_id": device["id"]}], action_ids=[action["id"]],
                        action_parameters={action["id"]: {"x": 1}})
    layout = {f"l1:{device['id']}": {"x": 1, "y": 2}}
    rewritten, new_layout, mapping = snap.regenerate_ids(
        {"object_types": [device], "actions": [action], "sentinels": [sentinel]}, layout
    )
    new_device = mapping[device["id"]]
    assert rewritten["actions"][0]["object_type_id"] == new_device
    assert rewritten["sentinels"][0]["action_ids"] == [mapping[action["id"]]]
    assert list(rewritten["sentinels"][0]["action_parameters"]) == [mapping[action["id"]]]
    assert list(new_layout) == [f"l1:{new_device}"]


def test_deterministic_keys() -> None:
    identity = snap.primary_key_identity({"id": "D1"})
    assert identity == "id:D1"
    key = snap.instance_key(1, "t", identity)
    assert key.startswith("oi_") and len(key) == 27 and key == snap.instance_key(1, "t", identity)
    assert snap.primary_key_identity({"b": 2, "a": 1}) == '{"a":"1","b":"2"}'
    assert snap.match_key({"b": "x", "a": "y"}) == snap.match_key({"a": "y", "b": "x"})


def test_version_numbers() -> None:
    assert next_draft_number("v1", ["v0", "v1", "v1.1", "v1.3"]) == "v1.4"
    assert next_draft_number("v1.2", []) == "v1.2.1"
    assert next_release_number(["v0"]) == "v1"
    assert next_release_number(["v1", "v3", "v2"]) == "v4"


def test_impact_marks_breaking_changes_and_hash_is_stable() -> None:
    device = _element("device", primary_key="id", properties=[{"name": "id", "type": "string"}, {"name": "t", "type": "number"}])
    base = {"object_types": [device]}
    candidate = {"object_types": [{**device, "properties": [{"name": "id", "type": "string"}]}]}
    diff = diff_snapshots(base, candidate)
    assert diff["total"] == {"added": 0, "modified": 1, "deleted": 0}
    assert any("删除了属性 t" in item["message"] for item in diff["breaking"])
    assert impact_hash(diff) == impact_hash(diff_snapshots(base, candidate))


def test_dataset_row_diff_by_write_mode() -> None:
    old = [{"id": "1", "v": "a"}, {"id": "2", "v": "b"}]
    new = [{"id": "1", "v": "a2"}, {"id": "3", "v": "c"}]
    upsert = {(item.row_pk, item.change_type) for item in diff_rows(old, new, ["id"], "upsert")}
    assert upsert == {("1", "updated"), ("3", "added")}
    overwrite = {(item.row_pk, item.change_type) for item in diff_rows(old, new, ["id"], "overwrite")}
    assert ("2", "deleted") in overwrite
    append = {(item.row_pk, item.change_type) for item in diff_rows(old, new, ["id"], "append")}
    assert append == {("3", "added")}
    assert row_pk({"a": "1", "b": "2"}, ["a", "b"]) == '["1","2"]'
    assert infer_type(["1", "2"]) == "integer" and infer_type(["1.5", "2"]) == "float" and infer_type(["x"]) == "string"


def _type_node(ontology_id: int, type_id: str, label: str, technical_name: str | None) -> dict:
    return {
        "id": f"{ontology_id}:type:{type_id}",
        "entity_id": type_id,
        "kind": "object_type",
        "label": label,
        "technical_name": technical_name,
        "ontology_id": ontology_id,
        "ontology_name": f"本体{ontology_id}",
    }


def test_network_bridge_groups_by_normalized_names() -> None:
    assert network.name_key("  Ｐｕｍｐ ") == network.name_key("pump") == "pump"
    assert network.name_key(None) == ""
    nodes = [
        _type_node(1, "a", "设备", "Equipment"),
        _type_node(2, "b", "装备", "ＥＱＵＩＰＭＥＮＴ"),  # 技术名全角大写，归一化后同名
        _type_node(3, "c", "装备 ", "gear"),  # 显示名同 b，经 b 传递并入同一组
        _type_node(1, "d", "产线", "line"),
        _type_node(1, "e", "产线", "line_2"),  # 同本体同名不成组
        _type_node(2, "f", "equipment", None),  # 显示名和别人的技术名不互相比较
    ]
    groups = network.bridge_groups(nodes)
    assert len(groups) == 1
    group = groups[0]
    assert [item["node_id"] for item in group["members"]] == ["1:type:a", "2:type:b", "3:type:c"]
    assert group["label"] == "设备" and group["key"] == "bridge:1:type:a"
    assert network.bridge_groups(nodes) == groups
    edges = network.bridge_edges(groups)
    assert {edge["id"] for edge in edges} == {
        "bridge:1:type:a::2:type:b",
        "bridge:1:type:a::3:type:c",
        "bridge:2:type:b::3:type:c",
    }
    assert {edge["label"] for edge in edges} == {"同名类型"}
    assert all(edge["bridge_group"] == group["key"] and edge["cross_ontology"] for edge in edges)


def test_network_bridge_edges_skip_same_ontology_members() -> None:
    nodes = [
        _type_node(1, "a", "设备", "device"),
        _type_node(1, "b", "设备", "device_alias"),
        _type_node(2, "c", "设备", "device"),
    ]
    groups = network.bridge_groups(nodes)
    assert [item["node_id"] for item in groups[0]["members"]] == ["1:type:a", "1:type:b", "2:type:c"]
    assert {edge["id"] for edge in network.bridge_edges(groups)} == {
        "bridge:1:type:a::2:type:c",
        "bridge:1:type:b::2:type:c",
    }


def test_network_graph_ontology_ids_dedupe_and_limit() -> None:
    assert network.graph_ontology_ids([3, 1, 3, 2]) == [3, 1, 2]
    assert len(network.graph_ontology_ids(list(range(1, 13)))) == 12
    with pytest.raises(AgentException) as too_many:
        network.graph_ontology_ids(list(range(1, 14)))
    assert too_many.value.code == "validation_failed" and too_many.value.status_code == 422
    assert too_many.value.message == "一次最多同时查看 12 个本体"
    with pytest.raises(AgentException) as empty:
        network.graph_ontology_ids([])
    assert empty.value.message == "请至少选择一个本体"


def test_conflict_sources_split_lake_from_runtime() -> None:
    """发布激活与灌入算数据湖，动作和其他写入方都是运行态；用户来源隐去标识。"""
    assert is_lake_source("pipeline") and is_lake_source("release://12")
    assert not is_lake_source("action://3") and not is_lake_source(None)
    assert safe_source("user://42") == "user://[redacted]" and safe_source(None) == "unknown"


def test_conflict_values_are_redacted_and_bounded() -> None:
    """同参考：敏感字段整值隐藏，令牌和内联口令打码，过长、过多、过深的内容折叠。"""
    assert redact("abc", "api_key") == "••••••（已隐藏）"
    assert redact("Bearer abcdefghijklmnop") == "[凭据已隐藏]"
    assert redact("password=hunter2 ok") == "password=[凭据已隐藏] ok"
    assert redact("x" * 600).endswith("…（已截断）")
    assert redact(list(range(25)))[-1] == "其余 5 项已折叠"
    assert redact({"a": {"b": {"c": {"d": {"e": 1}}}}}) == {"a": {"b": {"c": {"d": "[内容已折叠]"}}}}


def test_notification_rules_only_deliver_in_app() -> None:
    """同参考：只有站内通道可靠投递，外部通道拒绝而不伪造送达；收件人、正文不能为空。"""
    ok = {"type": "notification", "channel": "internal", "recipient": "值班", "message": "告警"}
    assert notification_errors([ok, {"type": "webhook"}]) == []
    assert notification_errors([{**ok, "channel": "in_app"}]) == []
    assert notification_errors([{**ok, "channel": "email"}]) == [
        "外部通知通道「email」尚未配置可靠投递器，已拒绝伪造 delivered"
    ]
    assert notification_errors([{**ok, "recipient": " "}]) == ["内部通知无法解析收件人"]
    assert notification_errors([{**ok, "message": ""}]) == ["内部通知消息不能为空"]


def test_mapping_target_resolution_follows_reference_order() -> None:
    """同参考：现存绑定 → 绑定失效或没绑定时按对象名、再按显示名匹配 → 无；bound 只认现存绑定。"""
    device = {"id": "t1", "name": "device", "display_name": "设备"}
    site = {"id": "t2", "name": "site", "display_name": "站点"}
    types = [device, site]
    bound = {"target_object_type_id": "t2", "entity_class": "device"}
    assert resolve_mapping_target(bound, types) is site and mapping_binding_mode(bound, types) == "bound"
    stale = {"target_object_type_id": "gone", "entity_class": "device"}
    assert resolve_mapping_target(stale, types) is device and mapping_binding_mode(stale, types) == "name_match"
    by_display = {"target_object_type_id": None, "entity_class": "站点"}
    assert resolve_mapping_target(by_display, types) is site
    unknown = {"target_object_type_id": None, "entity_class": "pump"}
    assert resolve_mapping_target(unknown, types) is None and mapping_binding_mode(unknown, types) == "auto_create"


def test_mapping_views_are_stripped_on_save() -> None:
    """解析结果只用于展示：叠加在读出的映射上，normalize_snapshot 保存前剥掉，不进快照和哈希。"""
    types = [{"id": "t1", "name": "device", "display_name": "设备"}]
    mapping = {"id": "m1", "entity_class": "device", "target_object_type_id": None, "field_mapping": {}}
    [view] = mapping_views([mapping], types)
    assert view["binding_mode"] == "name_match"
    assert view["resolved_object_type"] == {"id": "t1", "name": "device", "display_name": "设备"}
    stored = snap.normalize_snapshot({"mappings": [view]})["mappings"][0]
    assert "binding_mode" not in stored and "resolved_object_type" not in stored
    assert snap.snapshot_hash({"mappings": [view]}) == snap.snapshot_hash({"mappings": [mapping]})


def test_sentinel_parameter_sources_follow_reference() -> None:
    """同参考 _resolve_parameter_binding：主对象实例 ID、事件上下文（驼峰也认）、命中属性、固定值；取不到的不传。"""
    views = {"oi_1": InstanceView(key="oi_1", type_id="t", values={"temperature": 91}, properties={})}
    event = {"edge": "enter", "match_key": "mk", "occurred_at": "2026-12-02T00:00:00+00:00", "sentinel_id": "s1", "sentinel_name": "过热"}
    rendered = render_parameters(
        {
            "target": {"source_type": "primary_id"},
            "edge": {"source_type": "event", "property": "edge"},
            "name": {"sourceType": "event", "property": "sentinelName"},
            "temp": {"source_type": "property", "alias": "d", "property": "temperature"},
            "level": {"source_type": "constant", "value": "high"},
            "note": "{{event.edge}}：{{d.temperature}}",
            "missing": {"source_type": "event", "property": "nope"},
            "raw": {"plain": 1},
        },
        {"d": "oi_1"},
        views.get,
        datetime.now(UTC),
        primary="d",
        event=event,
    )
    assert rendered == {
        "target": "oi_1",
        "edge": "enter",
        "name": "过热",
        "temp": 91,
        "level": "high",
        "note": "enter：91",
        "raw": {"plain": 1},
    }


def test_pattern_aggregate_metric_and_threshold() -> None:
    """同参考 _aggregate_metric / _threshold_holds：count 数样本，其余要数值；没有样本时不出指标。"""
    assert aggregate_metric("count", ["a", 1]) == 2
    assert aggregate_metric("avg", [1, 2, 3]) == 2 and aggregate_metric("sum", [1, 2.5]) == 3.5
    assert aggregate_metric("min", [4, 2]) == 2 and aggregate_metric("max", [4, 2]) == 4
    assert aggregate_metric("avg", []) is None
    with pytest.raises(TypeError):
        aggregate_metric("sum", [1, "x"])
    assert threshold_holds("gte", 2, 2) and not threshold_holds("gt", 2, 2)
    assert threshold_holds("lte", 1, 2) and threshold_holds("lt", 1, 2)


def test_pattern_completion_condition() -> None:
    """同参考 _filter_completions_by_condition：按快照求值；引用了没走到的阶段判否；条件写错报错。"""
    now = datetime.now(UTC)
    completed = [
        ({"a": "k1", "b": "k2"}, {"a": {"amount": 1200}, "b": {"ok": True}}),
        ({"a": "k3", "b": "k4"}, {"a": {"amount": 10}, "b": {"ok": True}}),
        ({"a": "k5", "b": "k6"}, {"a": {"amount": 5000}}),
    ]
    assert filter_by_condition("", ["a", "b"], completed, now) == [m for m, _ in completed]
    assert filter_by_condition("a.amount > 1000", ["a", "b"], completed, now) == [{"a": "k1", "b": "k2"}, {"a": "k5", "b": "k6"}]
    assert filter_by_condition("a.amount > 1000 and b.ok", ["a", "b"], completed, now) == [{"a": "k1", "b": "k2"}]
    with pytest.raises(ValueError, match="模式条件"):
        filter_by_condition("a.amount >", ["a", "b"], completed[:1], now)

