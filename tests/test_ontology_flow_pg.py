"""本体模块端到端（真实 PostgreSQL）：数据集上传 → 建本体 → 保存草稿结构与映射 → 预检 → 试跑 → 影响分析 → 发布
→ 哨兵评估与动作执行 → 实例浏览、总览、本体网络 → 人审动作与裁决 → 数据集新版本后重新灌入 → 删除本体。

整个用例包在外层事务里，各工作单元以 create_savepoint 共享同一连接，结束时回滚，不留数据（含 lake 下的物理表）。
Neo4j 与 Redis 缓存在用例里关闭：投影围栏不启用，缓存直接查库。
"""

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession

import database.engine  # noqa: F401  副作用注册全部映射、软删过滤与变更捕获监听
from core.config import settings
from core.errors import AgentException
from harness.domain.tool import ToolContext
from dataset import actions as dataset_actions
from dataset import curated as curated_scripts
from dataset import service as dataset_scripts
from ontology import actions as ontology_actions
from ontology import service as ontology_scripts
from ontology import trial as trial_scripts
from ontology import workspace as workspace_scripts
from ontology.release import PromoteRequestValues
from ontology.schemas import (
    CanvasLayoutSaveRequest,
    CanvasPosition,
    DraftCreateRequest,
    OntologyCreateRequest,
    OntologyDomainCreateRequest,
    OntologyDomainUpdateRequest,
    OntologyUpdateRequest,
    WorkspaceSaveRequest,
)
from ontology_runtime import actions as runtime_actions
from ontology_runtime import governance as governance_scripts
from ontology_runtime import network as network_scripts
from ontology_runtime import service as runtime_scripts
from ontology_runtime.facts import FactWriter, property_facts
from ontology_runtime.models import (
    OntologyCdcOutboxRecord,
    OntologyFactRecord,
    OntologyObjectInstanceRecord,
)
from tests.fixtures.pg_engine import pg_engine
from tests.fixtures.shared_uow import SharedConnectionGateway
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord

pytestmark = pytest.mark.anyio

SITES = b"site_id,name,region\nS1,North Plant,north\nS2,South Plant,south\n"
DEVICES = (
    b"device_id,name,site_id,temperature,status\n"
    b"D1,Pump A,S1,90,ok\nD2,Pump B,S1,60,ok\nD3,Fan C,S2,70,ok\n"
)
DEVICES_V2 = (
    b"device_id,name,site_id,temperature,status\n"
    b"D1,Pump A,S1,90,alert\nD2,Pump B,S1,95,ok\nD3,Fan C,S2,70,ok\n"
)


class _Shared:
    def __init__(self, conn) -> None:
        self.conn = conn
        self.lock = asyncio.Lock()

    @asynccontextmanager
    async def session(self):
        async with self.lock:
            db = AsyncSession(bind=self.conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
            try:
                yield db
            finally:
                await db.close()


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(settings, "ontology_cache_enabled", False)
    monkeypatch.setattr(settings, "neo4j_uri", None)
    engine = pg_engine()
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达: {type(exc).__name__}")
    transaction = await conn.begin()
    shared = _Shared(conn)
    suffix = uuid.uuid4().hex[:12]
    async with shared.session() as db:
        user = UserRecord(email=f"onto-{suffix}@test.local", username=f"onto-{suffix}", password="x")
        workspace = WorkspaceRecord(name=f"onto-{suffix}", slug=f"onto-{suffix}", display_name="本体测试")
        db.add_all([user, workspace])
        await db.flush()
        db.add(
            WorkspaceMemberRecord(
                workspace_id=workspace.id, user_id=user.id, role="owner", joined_at=datetime.now(UTC)
            )
        )
        await db.commit()
        ids = (user.id, workspace.id)
    try:
        yield SharedConnectionGateway(shared.session), ids
    finally:
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


def _structure(sites_id: int, devices_id: int) -> dict:
    site, device, link = (str(uuid.uuid4()) for _ in range(3))
    fn, action, sentinel = (str(uuid.uuid4()) for _ in range(3))
    prop = lambda name, type_="string", **extra: {  # noqa: E731
        "id": str(uuid.uuid4()),
        "name": name,
        "display_name": name,
        "type": type_,
        "required": extra.pop("required", False),
        **extra,
    }
    return {
        "ids": {"site": site, "device": device, "link": link, "action": action, "sentinel": sentinel},
        "object_types": [
            {
                "id": site,
                "name": "site",
                "display_name": "站点",
                "primary_key": "site_id",
                "properties": [prop("site_id", required=True), prop("name"), prop("region")],
            },
            {
                "id": device,
                "name": "device",
                "display_name": "设备",
                "primary_key": "device_id",
                "properties": [
                    prop("device_id", required=True),
                    prop("name"),
                    prop("temperature", "number"),
                    prop("status"),
                    prop("temp_f", "number", source="computed", function_id=fn),
                ],
            },
        ],
        "link_types": [
            {
                "id": link,
                "name": "located_at",
                "display_name": "位于",
                "source_object_type_id": device,
                "target_object_type_id": site,
                "cardinality": "many-to-one",
            }
        ],
        "functions": [
            {
                "id": fn,
                "name": "to_fahrenheit",
                "display_name": "华氏温度",
                "function_type": "object",
                "language": "expression",
                "target_object_type_id": device,
                "parameters": [],
                "return_type": "number",
                "body": "temperature * 1.8 + 32",
                "enabled": True,
            },
            {
                "id": str(uuid.uuid4()),
                "name": "avg_temperature",
                "display_name": "平均温度",
                "function_type": "object_set",
                "language": "expression",
                "target_object_type_id": device,
                "parameters": [],
                "return_type": "number",
                "body": "avg(objects.temperature)",
                "enabled": True,
            },
        ],
        "actions": [
            {
                "id": action,
                "name": "mark_alert",
                "display_name": "标记告警",
                "object_type_id": device,
                "parameters": [{"id": str(uuid.uuid4()), "name": "level", "type": "string", "required": True}],
                "rules": [
                    {
                        "id": str(uuid.uuid4()),
                        "type": "update_property",
                        "name": "置为告警",
                        "enabled": True,
                        "order": 1,
                        "config": {
                            "type": "update_property",
                            "target_property": "status",
                            "value_source": "parameter",
                            "value": "level",
                        },
                    },
                    {
                        "id": str(uuid.uuid4()),
                        "type": "notification",
                        "name": "通知值班",
                        "enabled": True,
                        "order": 2,
                        "config": {
                            "type": "notification",
                            "channel": "internal",
                            "recipient_source": "constant",
                            "recipient": "运维值班",
                            "message_template": "设备 {{device_id}} 状态改为 {{level}}",
                        },
                    },
                ],
                "requires_approval": False,
            }
        ],
        "sentinels": [
            {
                "id": sentinel,
                "name": "overheat",
                "display_name": "设备过热",
                "bindings": [{"alias": "d", "object_type_id": device}],
                "links": [],
                "condition": "d.temperature > 80",
                "action_ids": [action],
                "action_parameters": {action: {"level": "alert"}},
                "on_change": True,
                "on_schedule": False,
                "scan_interval_seconds": 300,
                "trigger_mode": "on_enter",
                "muted": False,
                "enabled": True,
            }
        ],
        "mappings": [
            {
                "id": str(uuid.uuid4()),
                "curated_dataset_id": sites_id,
                "entity_class": "site",
                "field_mapping": {"site_id": "site_id", "name": "name", "region": "region"},
                "target_object_type_id": site,
                "status": "active",
                "confidence": None,
            },
            {
                "id": str(uuid.uuid4()),
                "curated_dataset_id": devices_id,
                "entity_class": "device",
                "field_mapping": {
                    "device_id": "device_id",
                    "name": "name",
                    "temperature": "temperature",
                    "status": "status",
                    "__primary_key__": "device_id",
                    "__auto_apply_on_version__": True,
                },
                "target_object_type_id": device,
                "status": "active",
                "confidence": None,
            },
        ],
        "link_mappings": [
            {
                "id": str(uuid.uuid4()),
                "src_dataset_id": devices_id,
                "tgt_dataset_id": sites_id,
                "edge_dataset_id": None,
                "relation_type": "located_at",
                "src_key": "site_id",
                "tgt_key": "site_id",
                "status": "active",
                "link_type_id": link,
                "field_mapping": {},
            }
        ],
    }


async def test_ontology_end_to_end(env) -> None:
    uow, (user_id, ws) = env

    # ---------- 数据集
    sites = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="sites.csv", data=SITES, name="sites", kind="raw", primary_key="site_id", write_mode="upsert"
    )
    devices = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="devices.csv", data=DEVICES, name="devices", kind="raw", primary_key="device_id", write_mode="upsert"
    )
    preview = await dataset_actions.preview_dataset(uow, ws, devices.id, 0, 20)
    assert preview.total_rows == 3 and preview.rows[0]["temperature"] == 90
    schema = await dataset_actions.dataset_schema(uow, ws, devices.id)
    assert {column.name: column.type for column in schema.columns}["temperature"] == "integer"
    overview_page = await uow.read(dataset_scripts.list_overview, ws, 1, 20, None)
    assert overview_page.total == 2

    # ---------- 本体与草稿：出生即有空的 v0 发布，改结构要从 v0 分出草稿
    created = await uow.write(ontology_scripts.create_ontology, ws, user_id, OntologyCreateRequest(name="设备运维", domain="制造"))
    assert created.status == "published" and created.version == "v0" and created.domain == "制造"
    assert created.current_release_id is not None and created.current_release_version == "v0"
    with pytest.raises(AgentException) as conflict:
        await uow.write(ontology_scripts.create_ontology, ws, user_id, OntologyCreateRequest(name="设备运维", domain="制造"))
    assert conflict.value.code == "ontology_name_conflict"
    baseline = await uow.read(workspace_scripts.read_current_workspace, ws, created.id)
    assert baseline.workspace_mode == "release" and not baseline.editable and baseline.object_types == []
    first = await uow.write(ontology_scripts.create_draft, ws, created.id, created.current_release_id, user_id, DraftCreateRequest())
    assert first.version_number == "v0.1" and first.base_release_id == created.current_release_id
    draft_id = first.id
    workspace = await uow.read(workspace_scripts.read_version_workspace, ws, created.id, draft_id)
    assert workspace.editable and workspace.workspace_mode == "draft"

    structure = _structure(sites.id, devices.id)
    payload = WorkspaceSaveRequest(base_revision=workspace.revision, **{k: v for k, v in structure.items() if k != "ids"})
    saved = await uow.write(workspace_scripts.save_version_workspace, ws, created.id, draft_id, payload)
    assert saved.revision != workspace.revision and len(saved.object_types) == 2
    with pytest.raises(AgentException) as stale:
        await uow.write(workspace_scripts.save_version_workspace, ws, created.id, draft_id, payload)
    assert stale.value.code == "conflict" and stale.value.details["current_revision"] == saved.revision
    layout = await uow.write(
        workspace_scripts.save_layout,
        ws,
        created.id,
        CanvasLayoutSaveRequest(version_id=draft_id, positions={f"l1:{structure['ids']['device']}": CanvasPosition(x=10.4, y=20.6)}),
    )
    assert layout.positions[f"l1:{structure['ids']['device']}"] == {"x": 10, "y": 21}

    # ---------- 预检、试跑、影响分析、发布
    preflight = await uow.read(trial_scripts.read_preflight, ws, created.id, draft_id)
    assert preflight["ok"], preflight
    trial = await ontology_actions.run_trial(uow, ws, created.id, draft_id, user_id)
    assert trial.status == "passed", trial.result
    assert trial.result["counts"]["objects"] == 5 and trial.result["counts"]["links"] == 3
    preview_sentinel = trial.result["sentinels"][0]
    assert preview_sentinel["matched"] == 1 and preview_sentinel["planned_actions"] == 1
    trial_workspace = await uow.read(workspace_scripts.read_version_workspace, ws, created.id, draft_id)
    assert trial_workspace.workspace_mode == "trial" and len(trial_workspace.instances) == 5
    impact = await uow.read(trial_scripts.read_impact, ws, created.id, draft_id)
    assert impact["release_readiness"]["ready"], impact["release_readiness"]
    assert impact["impact_hash"] == trial.impact_hash
    with pytest.raises(AgentException) as mismatch:
        await ontology_actions.promote(uow, ws, created.id, draft_id, user_id, PromoteRequestValues(trial.id, "x" * 64, None))
    assert mismatch.value.code == "impact_hash_mismatch"
    release = await ontology_actions.promote(
        uow, ws, created.id, draft_id, user_id, PromoteRequestValues(trial.id, impact["impact_hash"], "首发")
    )
    assert release.version_number == "v1" and release.node_kind == "release"
    detail = await uow.read(ontology_scripts.read_ontology, ws, created.id)
    assert detail.status == "published" and detail.current_release_id == release.id and detail.entity_count == 2

    # ---------- 哨兵评估：release_activation 触发全量评估，过热设备被标记告警
    while await runtime_actions.process_outbox_batch(uow):
        pass
    firings = await uow.read(governance_scripts.read_firings, ws, created.id, None, 10)
    # 发布激活那次命中并执行了动作；动作改了实例又级联出一次评估，命中集没变，记为 no_change。
    assert [item["status"] for item in firings] == ["no_change", "fired"], firings
    # 同参考：动作结果自带效果、错误和校验错误，不依赖动作日志也能看全
    [result] = firings[1]["action_results"]
    assert result["status"] == "success" and result["edge"] == "enter" and result["match_key"]
    assert result["target_instance_id"] and result["effects"] and result["error_message"] is None
    assert result["validation_errors"] == []
    # 站内通知（同参考 Notification）：和动作同一事务写入，带哨兵、动作日志和相关实例
    [notice] = await uow.read(governance_scripts.read_notifications, ws, created.id, None, False, 50)
    assert (notice["channel"], notice["recipient"], notice["status"]) == ("internal", "运维值班", "delivered")
    assert notice["body"] == "设备 D1 状态改为 alert" and notice["subject"] == "标记告警"
    assert notice["sentinel_id"] == structure["ids"]["sentinel"] and notice["action_log_id"] == result["log_id"]
    assert notice["related_object_id"] == result["target_instance_id"] and notice["ontology_release_id"] == release.id
    assert any(item["type"] == "notification" and item["status"] == "delivered" for item in result["effects"])
    page = await uow.read(
        runtime_scripts.read_object_page, ws, created.id, structure["ids"]["device"], 1, 20, None, {"device_id": ["D1"]}, None
    )
    assert page["total"] == 1 and page["items"][0]["properties"]["status"] == "alert"
    assert page["items"][0]["computed"]["temp_f"] == 194
    logs = await uow.read(governance_scripts.read_action_logs, ws, created.id, 20)
    assert logs[0]["status"] == "success" and logs[0]["trigger_source"].startswith("sentinel:")
    facts = await uow.read(runtime_scripts.read_instance_facts, ws, created.id, page["items"][0]["id"], None, 0, 50)
    assert any(item["property_name"] == "status" and item["value"] == "alert" for item in facts)
    # 来源数据版本（同参考事实抽屉）：发布写入的事实带 devices 的版本，动作写入的不带
    from_lake = next(item for item in facts if item["property_name"] == "temperature")
    assert from_lake["source_dataset_version_id"] and from_lake["source_dataset_version"] == "devices v1"
    from_action = next(item for item in facts if item["property_name"] == "status" and item["value"] == "alert")
    assert from_action["source_dataset_version_id"] is None and from_action["source_dataset_version"] is None
    recent = await uow.read(governance_scripts.read_recent_facts, ws, created.id, None, "property", 50)
    assert any(item["source_dataset_version"] == "devices v1" for item in recent)
    # 时态回放（同参考 instance_as_of）：动作改状态之前是 ok，现在是 alert；发布之前实例还不存在。
    # 用例整个包在一个外层事务里，now() 不变，所有事实的记录时间相同；把动作写的事实挪后 1 秒，还原真实的先后
    d1_key = page["items"][0]["id"]

    def shift_action_facts(db) -> None:
        db.execute(
            sa_update(OntologyFactRecord)
            .where(OntologyFactRecord.subject_key == d1_key, OntologyFactRecord.source.like("action://%"))
            .values(recorded_at=OntologyFactRecord.recorded_at + timedelta(seconds=1))
        )

    await uow.write(shift_action_facts)
    alert_at = datetime.fromisoformat(from_action["recorded_at"]) + timedelta(seconds=1)
    before = await uow.read(runtime_scripts.read_instance_as_of, ws, created.id, d1_key, alert_at - timedelta(microseconds=1))
    assert before["exists"] and before["properties"]["status"] == "ok" and before["computed"]["temp_f"] == 194
    assert before["facts"]["status"]["source"].startswith("release://") and 0 < before["total_facts"] < len(facts)
    now = await uow.read(runtime_scripts.read_instance_as_of, ws, created.id, d1_key, alert_at)
    assert now["properties"]["status"] == "alert" and now["total_facts"] == len(facts)
    born_at = datetime.fromisoformat(from_lake["recorded_at"])
    unborn = await uow.read(runtime_scripts.read_instance_as_of, ws, created.id, d1_key, born_at - timedelta(microseconds=1))
    assert (unborn["exists"], unborn["properties"], unborn["total_facts"]) == (False, {}, 0)
    with pytest.raises(AgentException) as unknown:
        await uow.read(runtime_scripts.read_instance_as_of, ws, created.id, "oi_missing", datetime.now(UTC))
    assert unknown.value.code == "instance_not_found"

    # ---------- 哨兵启停、静默与手动触发（同参考 operational-state 与 run）
    sentinel_id = structure["ids"]["sentinel"]
    [online] = await uow.read(governance_scripts.read_sentinels, ws, created.id, None)
    assert online["enabled"] and not online["muted"] and online["release_id"] == release.id
    generation = online["enable_generation"]
    manual = await runtime_actions.run_sentinels(uow, ws, created.id)
    # D1 已在命中集里：手动触发照边沿语义记为 no_change，不重复执行动作
    assert (manual["evaluated"], manual["fired"], manual["no_change"]) == (1, 0, 1), manual
    assert manual["firings"][0]["trigger_source"] == "manual" and manual["firings"][0]["id"]
    # 静默不换代；发布不是当前发布、代次过期都拒绝
    muted = await runtime_actions.set_sentinel_state(uow, ws, created.id, sentinel_id, None, True, release.id, generation)
    assert muted["muted"] and muted["status"] == "shadow" and muted["enable_generation"] == generation
    with pytest.raises(AgentException) as old_release:
        await runtime_actions.set_sentinel_state(uow, ws, created.id, sentinel_id, False, None, created.current_release_id, generation)
    assert old_release.value.code == "release_context_changed"
    disabled = await runtime_actions.set_sentinel_state(uow, ws, created.id, sentinel_id, False, False, release.id, generation)
    assert not disabled["enabled"] and disabled["enable_generation"] == generation
    assert (await runtime_actions.run_sentinels(uow, ws, created.id))["evaluated"] == 0
    # 停用清掉了命中；再启用换代，并写一条 builtin_activation 按现有实例评估：D1 重新进入，再次执行动作
    enabled = await runtime_actions.set_sentinel_state(uow, ws, created.id, sentinel_id, True, None, release.id, generation)
    assert enabled["enabled"] and enabled["enable_generation"] == generation + 1
    with pytest.raises(AgentException) as stale:
        await runtime_actions.set_sentinel_state(uow, ws, created.id, sentinel_id, False, None, release.id, generation)
    assert stale.value.code == "sentinel_state_conflict" and stale.value.details["current_generation"] == generation + 1
    while await runtime_actions.process_outbox_batch(uow):
        pass
    latest = await uow.read(governance_scripts.read_firings, ws, created.id, None, 10)
    assert next(item for item in latest if item["trigger_source"] == "manual")["status"] == "fired", latest

    # ---------- CDC 状态：默认只看当前发布；死信或重试让状态异常；测试里没起 Worker
    cdc = await runtime_actions.cdc_status(uow, ws, created.id, None, False)
    assert cdc["scope"] == "current_release" and cdc["release_id"] == release.id
    assert cdc["quiescent"] and cdc["durable"]["completed"] >= 1 and cdc["durable"]["dead"] == 0
    assert cdc["worker_alive"] is False and cdc["healthy"] is (not settings.ontology_workers_enabled)

    def dead_letter(db) -> None:
        db.add(
            OntologyCdcOutboxRecord(
                chain_id=str(uuid.uuid4()), ontology_id=created.id, release_id=release.id,
                event_kind="scheduled_scan", sentinel_id=sentinel_id, status="dead", attempts=4, last_error="boom",
            )
        )

    await uow.write(dead_letter)
    cdc = await runtime_actions.cdc_status(uow, ws, created.id, None, False)
    assert cdc["durable"]["dead"] == 1 and cdc["healthy"] is False and cdc["quiescent"]
    assert [item["error"] for item in cdc["dead_letters"]] == ["boom"]
    assert (await runtime_actions.cdc_status(uow, ws, created.id, created.current_release_id, False))["durable"]["dead"] == 0
    history = await runtime_actions.cdc_status(uow, ws, created.id, None, True)
    assert history["scope"] == "history" and history["release_id"] is None and history["recent_events"]

    # ---------- 集合指标（同参考 compute_object_set_aggregates）：对象集函数在当前发布的全部实例上求值
    [metric] = await uow.read(governance_scripts.read_object_set_aggregates, ws, created.id, structure["ids"]["device"])
    assert (metric["display_name"], metric["success"], metric["client_side"]) == ("平均温度", True, False)
    assert round(metric["result"], 2) == round((90 + 60 + 70) / 3, 2) and metric["error"] is None
    assert await uow.read(governance_scripts.read_object_set_aggregates, ws, created.id, structure["ids"]["site"]) == []

    # ---------- 浏览、总览、网络
    catalog = await uow.read(runtime_scripts.read_catalog, ws, created.id)
    assert {item["instance_count"] for item in catalog["object_types"]} == {2, 3}
    stats = await uow.read(runtime_scripts.read_type_stats, ws, created.id, structure["ids"]["device"], None)
    assert stats["total"] == 3
    links = await uow.read(runtime_scripts.read_link_page, ws, created.id, structure["ids"]["link"], 1, 20, None, {})
    assert links["total"] == 3 and links["items"][0]["source_object"]["label"]
    overview = await uow.read(governance_scripts.read_overview, ws, created.id)
    assert overview["data"]["instances"] == 5 and overview["data"]["link_instances"] == 3
    graph = await uow.read(network_scripts.read_network_graph, ws, [created.id], 2, None, 20, True)
    assert graph["meta"]["node_count"] == 2 + 5
    device_key = page["items"][0]["id"]
    # 搜索同参考也匹配派生值：D1 的 temp_f=194 只出现在 computed 里
    searched = await uow.read(network_scripts.read_network_graph, ws, [created.id], 2, "194", 20, True)
    assert f"{created.id}:instance:{device_key}" in {item["id"] for item in searched["nodes"] if item["kind"] == "instance"}
    # 一次最多 12 个本体，超过直接 422；重复的 ID 先去重
    with pytest.raises(AgentException) as too_many:
        await uow.read(network_scripts.read_network_graph, ws, list(range(1, 14)), 1, None, 20, True)
    assert too_many.value.code == "validation_failed" and too_many.value.message == "一次最多同时查看 12 个本体"
    deduped = await uow.read(network_scripts.read_network_graph, ws, [created.id, created.id], 1, None, 20, True)
    assert [item["id"] for item in deduped["ontologies"]] == [created.id]
    site_key = next(item["target_object"]["id"] for item in links["items"] if item["source_object"]["id"] == device_key)
    paths = await uow.read(network_scripts.find_paths, ws, created.id, device_key, site_key, "both", 5, 3)
    assert paths["found"]
    impact_net = await uow.read(network_scripts.analyze_impact, ws, created.id, site_key, "region", "east", "both", 3)
    assert impact_net["summary"]["direct"] >= 1
    # 固定建图时的发布：带当前发布照常读；带旧发布（v0）说明画布已过期，三个分析接口都拒绝
    assert graph["ontologies"][0]["release_id"] == release.id
    pinned = await uow.read(network_scripts.read_instance_detail, ws, created.id, device_key, release.id)
    assert pinned["id"] == device_key
    for script, args in (
        (network_scripts.read_instance_detail, (device_key,)),
        (network_scripts.find_paths, (device_key, site_key, "both", 5, 3)),
        (network_scripts.analyze_impact, (site_key, "region", "east", "both", 3)),
    ):
        with pytest.raises(AgentException) as moved:
            await uow.read(script, ws, created.id, *args, created.current_release_id)
        assert moved.value.code == "release_context_changed"
        assert moved.value.details["current_release_id"] == release.id

    # ---------- 人审：切到 L1 后手动执行进入待审批，批准后执行
    stat = await uow.write(governance_scripts.set_autonomy_level, ws, created.id, structure["ids"]["action"], "L1", user_id)
    assert stat["level"] == "L1"
    # 当前发布的工作区叠加审批闸门的生效值：快照里是不需审批，切到 L1 后显示需审批
    gated = await uow.read(workspace_scripts.read_current_workspace, ws, created.id)
    assert next(item for item in gated.actions if item["id"] == structure["ids"]["action"])["requires_approval"] is True
    d3 = await uow.read(
        runtime_scripts.read_object_page, ws, created.id, structure["ids"]["device"], 1, 20, None, {"device_id": ["D3"]}, None
    )
    pending = await runtime_actions.run_action(
        uow, ws, created.id, structure["ids"]["action"], d3["items"][0]["id"], {"level": "watch"}, False, user_id
    )
    assert pending["status"] == "pending"
    queue = await uow.read(governance_scripts.read_pending_actions, ws, created.id, None)
    assert [item["id"] for item in queue] == [pending["id"]]
    decided = await runtime_actions.decide(uow, ws, created.id, pending["id"], "approved", "确认", None, user_id)
    assert decided["execution_log"]["status"] == "success"
    assert decided["pending_log"]["related_log_id"] == decided["execution_log"]["id"]
    with pytest.raises(AgentException) as twice:
        await runtime_actions.decide(uow, ws, created.id, pending["id"], "rejected", None, None, user_id)
    assert twice.value.code == "decision_already_made"
    function = await uow.read(
        governance_scripts.run_function_test, ws, created.id, structure["functions"][0]["id"], {}, d3["items"][0]["id"], None
    )
    assert function["success"] and function["result"] == 158, function

    # ---------- 新版本 + 重新灌入：D2 升温进入命中
    await dataset_actions.upload_manual_version(
        uow, ws, devices.id, filename="devices.csv", data=DEVICES_V2
    )
    mapping_id = structure["mappings"][1]["id"]
    applied = await runtime_actions.apply_mapping(uow, ws, created.id, mapping_id, user_id)
    assert applied["total_entities"] == 3 and applied["total_relations"] == 3
    assert applied["sentinel_dispatch"]["evaluated"] >= 1
    d2 = await uow.read(
        runtime_scripts.read_object_page, ws, created.id, structure["ids"]["device"], 1, 20, None, {"device_id": ["D2"]}, None
    )
    assert d2["items"][0]["properties"]["temperature"] == 95
    current = await uow.read(workspace_scripts.read_current_workspace, ws, created.id)
    assert current.mappings[1]["field_mapping"]["__applied_dataset_version_id__"]
    # 同参考 list_mappings：读出的对象映射带后端的解析结果
    assert current.mappings[1]["binding_mode"] == "bound"
    assert current.mappings[1]["resolved_object_type"]["id"] == structure["ids"]["device"]
    # 关系映射按角色回填：源端是刚灌入的 devices 新版本，目标端是发布时固定的 sites 版本
    link_fields = current.link_mappings[0]["field_mapping"]
    assert link_fields["__applied_source_version_id__"] == current.mappings[1]["field_mapping"]["__applied_dataset_version_id__"]
    assert link_fields["__applied_target_version_id__"] == current.mappings[0]["field_mapping"]["__applied_dataset_version_id__"]
    assert "__applied_dataset_version_id__" not in link_fields and "__applied_edge_version_id__" not in link_fields

    # ---------- 分出新草稿、删除草稿、导出导入
    draft = await uow.write(ontology_scripts.create_draft, ws, created.id, release.id, user_id, DraftCreateRequest())
    assert draft.version_number == "v1.1" and draft.base_release_id == release.id
    removed = await uow.write(ontology_scripts.delete_draft, ws, created.id, draft.id)
    assert removed.version_number == "v1.1"
    again = await uow.write(ontology_scripts.create_draft, ws, created.id, release.id, user_id, DraftCreateRequest())
    assert again.version_number == "v1.2"
    # 草稿照快照原值显示；发布时没改过的动作沿用线上的闸门
    draft_ws = await uow.read(workspace_scripts.read_version_workspace, ws, created.id, again.id)
    assert next(item for item in draft_ws.actions if item["id"] == structure["ids"]["action"])["requires_approval"] is False

    # ---------- 恢复草稿：v1、v2 都发布后从历史发布 v1 恢复，草稿以当前发布 v2 作验证基线
    second_trial = await ontology_actions.run_trial(uow, ws, created.id, again.id, user_id)
    assert second_trial.status == "passed", second_trial.result
    second_impact = await uow.read(trial_scripts.read_impact, ws, created.id, again.id)
    v2 = await ontology_actions.promote(
        uow, ws, created.id, again.id, user_id, PromoteRequestValues(second_trial.id, second_impact["impact_hash"], None)
    )
    assert v2.version_number == "v2"
    v2_ws = await uow.read(workspace_scripts.read_current_workspace, ws, created.id)
    assert next(item for item in v2_ws.actions if item["id"] == structure["ids"]["action"])["requires_approval"] is True
    recovery = {"recovery_mode": "current_release_trial"}
    with pytest.raises(AgentException) as stale_base:
        await uow.write(
            ontology_scripts.create_draft, ws, created.id, release.id, user_id,
            DraftCreateRequest(**recovery, expected_current_release_id=release.id),
        )
    assert stale_base.value.code == "release_context_changed"
    assert stale_base.value.details == {"expected_current_release_id": release.id, "current_release_id": v2.id}
    with pytest.raises(AgentException) as not_historical:
        await uow.write(
            ontology_scripts.create_draft, ws, created.id, v2.id, user_id,
            DraftCreateRequest(**recovery, expected_current_release_id=v2.id),
        )
    assert not_historical.value.code == "release_context_changed"
    recovered = await uow.write(
        ontology_scripts.create_draft, ws, created.id, release.id, user_id,
        DraftCreateRequest(**recovery, expected_current_release_id=v2.id),
    )
    assert recovered.version_number == "v1.3" and recovered.parent_version_id == release.id
    assert recovered.base_release_id == v2.id
    recovered_impact = await uow.read(trial_scripts.read_impact, ws, created.id, recovered.id)
    assert recovered_impact["base_outdated"] is False
    assert recovered_impact["release_readiness"]["repair_strategy"] == "create_draft"
    assert recovered_impact["release_readiness"]["repair_source_version_id"] == recovered.id
    recovered_preflight = await uow.read(trial_scripts.read_preflight, ws, created.id, recovered.id)
    assert next(item for item in recovered_preflight["checks"] if item["id"] == "base_up_to_date")["status"] == "pass"

    # ---------- 运行态冲突：动作把 D3 改成数据湖里没有的值，新试跑会把它改回去，列为冲突并阻断发布
    d3_key = d3["items"][0]["id"]
    held = await runtime_actions.run_action(
        uow, ws, created.id, structure["ids"]["action"], d3_key, {"level": "hold"}, False, user_id
    )
    approved = await runtime_actions.decide(uow, ws, created.id, held["id"], "approved", None, None, user_id)
    assert approved["execution_log"]["status"] == "success"
    third = await uow.write(ontology_scripts.create_draft, ws, created.id, v2.id, user_id, DraftCreateRequest())
    third_trial = await ontology_actions.run_trial(uow, ws, created.id, third.id, user_id)
    assert third_trial.status == "passed", third_trial.result
    third_impact = await uow.read(trial_scripts.read_impact, ws, created.id, third.id)
    readiness = third_impact["release_readiness"]
    report = readiness["runtime_state_conflicts"]
    assert not readiness["ready"] and readiness["repair_strategy"] is None
    assert [item["code"] for item in readiness["errors"]] == ["runtime_state_conflict"]
    assert (report["total_count"], report["property_conflict_count"], report["truncated"]) == (1, 1, False)
    [conflict] = report["items"]
    assert (conflict["resource_kind"], conflict["object_id"], conflict["property"]) == ("objectProperty", d3_key, "status")
    assert (conflict["current"], conflict["candidate"], conflict["candidate_present"]) == ("hold", "ok", True)
    assert conflict["source"] == f"action://{approved['execution_log']['id']}" and conflict["fact_id"]
    with pytest.raises(AgentException) as blocked:
        await ontology_actions.promote(
            uow, ws, created.id, third.id, user_id, PromoteRequestValues(third_trial.id, third_impact["impact_hash"], None)
        )
    assert blocked.value.code == "runtime_state_conflict"
    assert blocked.value.details["runtime_state_conflicts"]["items"][0]["fact_id"] == conflict["fact_id"]

    # 动作建出来、数据湖里没有的对象：候选会删掉它，对象和它的属性都列为冲突
    def runtime_only_object(db) -> None:
        db.add(
            OntologyObjectInstanceRecord(
                ontology_id=created.id, release_id=v2.id, object_type_id=structure["ids"]["device"],
                instance_key="oi_runtime_only", primary_key_value="D9", properties={"device_id": "D9"},
                computed={}, source="action",
            )
        )
        writer = FactWriter(db, created.id, v2.id)
        writer.extend(
            property_facts(
                subject_key="oi_runtime_only", type_id=structure["ids"]["device"], old=None, new={"device_id": "D9"},
                computed_old=None, computed_new=None, source="action://0",
            )
        )
        writer.flush()

    await uow.write(runtime_only_object)
    report = (await uow.read(trial_scripts.read_impact, ws, created.id, third.id))["release_readiness"]["runtime_state_conflicts"]
    assert (report["total_count"], report["object_conflict_count"], report["property_conflict_count"]) == (3, 1, 2)
    removed_object = next(item for item in report["items"] if item["resource_kind"] == "object")
    assert removed_object["object_id"] == "oi_runtime_only" and removed_object["candidate"] == {"exists": False}
    assert removed_object["source"] == "action://0" and removed_object["current"]["properties"] == {"device_id": "D9"}
    package = await uow.read(ontology_scripts.export_ontology, ws, created.id)
    imported = await uow.write(ontology_scripts.import_ontology, ws, user_id, package.model_dump(mode="json"))
    assert imported.ontology.name == "设备运维（2）" and imported.counts["object_types"] == 2
    assert imported.version.version_number == "v0" and imported.ontology.current_release_id == imported.version.id
    imported_ws = await uow.read(workspace_scripts.read_version_workspace, ws, imported.ontology.id, imported.version.id)
    assert {item["id"] for item in imported_ws.object_types}.isdisjoint(
        {structure["ids"]["site"], structure["ids"]["device"]}
    )

    # ---------- 删除本体：运行态清空
    await ontology_actions.remove_ontology(uow, ws, created.id)
    with pytest.raises(AgentException) as gone:
        await uow.read(ontology_scripts.read_ontology, ws, created.id)
    assert gone.value.code == "ontology_not_found"


async def test_curated_dataset_review_and_history(env) -> None:
    # 成品数据集只由数据任务入湖产生；夹具在 test_dataset_curated_pg（它也从本文件取样例数据，故在此处导入）。
    from tests.test_dataset_curated_pg import _curated, _version

    uow, (user_id, ws) = env
    curated = await _curated(uow, ws, user_id, "sites_curated", SITES, "site_id")
    with pytest.raises(AgentException) as pending:
        await dataset_actions.preview_dataset(uow, ws, curated.id, 0, 20)
    assert pending.value.code == "dataset_review_pending"
    versions = await uow.read(dataset_scripts.list_versions, ws, curated.id)
    await uow.write(curated_scripts.approve_review, ws, user_id, versions[0].id, "")
    preview = await dataset_actions.preview_dataset(uow, ws, curated.id, 0, 20)
    assert preview.total_rows == 2
    second = await _version(
        uow, curated.id, b"site_id,name,region\nS1,North Plant,east\nS3,West,west\n", ws
    )
    assert second.version_no == 2 and second.review_status == "pending_review"
    # 待审核的新版本已写进物理表；按变更集倒推能还原已批准的第 1 版。
    service_content = await uow.read(dataset_scripts.read_dataset_content, ws, curated.id, False, 0, None)
    assert service_content.total_rows == 2
    listed = await uow.read(curated_scripts.list_curated_page, ws, "", "", 1, 20, False)
    assert listed[0].status == "pending_review"


async def test_domain_crud(env) -> None:
    """领域增删改：工作区内重名报错；改名后本体读到新名称；在用的领域不能删；删掉后同名可以再建。"""
    uow, (user_id, ws) = env
    energy = await uow.write(
        ontology_scripts.create_domain, ws, user_id, OntologyDomainCreateRequest(name=" 能源 ", description="场站")
    )
    assert energy.name == "能源" and energy.ontology_count == 0 and energy.created_by
    with pytest.raises(AgentException) as duplicate:
        await uow.write(ontology_scripts.create_domain, ws, user_id, OntologyDomainCreateRequest(name="能源"))
    assert duplicate.value.code == "domain_name_conflict"

    # 新建本体时填了不存在的领域名，后端一并创建
    created = await uow.write(ontology_scripts.create_ontology, ws, user_id, OntologyCreateRequest(name="电站", domain="新能源"))
    domains = {item.name: item for item in await uow.read(ontology_scripts.list_domains, ws, None)}
    assert set(domains) == {"能源", "新能源"} and domains["新能源"].ontology_count == 1
    with pytest.raises(AgentException) as taken:
        await uow.write(ontology_scripts.update_domain, ws, energy.id, OntologyDomainUpdateRequest(name="新能源"))
    assert taken.value.code == "domain_name_conflict"

    renamed = await uow.write(
        ontology_scripts.update_domain, ws, domains["新能源"].id, OntologyDomainUpdateRequest(name="光伏")
    )
    assert renamed.name == "光伏" and renamed.description == "" and renamed.ontology_count == 1
    assert (await uow.read(ontology_scripts.read_ontology, ws, created.id)).domain == "光伏"
    page = await uow.read(ontology_scripts.list_ontologies, ws, None, "光伏", 1, 20)
    assert [item.id for item in page.items] == [created.id]

    with pytest.raises(AgentException) as in_use:
        await uow.write(ontology_scripts.delete_domain, ws, renamed.id)
    assert in_use.value.code == "domain_in_use" and in_use.value.details == {"ontology_count": 1}

    await uow.write(ontology_scripts.update_ontology, ws, created.id, user_id, OntologyUpdateRequest(domain="能源"))
    assert (await uow.write(ontology_scripts.delete_domain, ws, renamed.id)).deleted
    with pytest.raises(AgentException) as missing:
        await uow.write(ontology_scripts.delete_domain, ws, renamed.id)
    assert missing.value.code == "domain_not_found"
    again = await uow.write(ontology_scripts.create_domain, ws, user_id, OntologyDomainCreateRequest(name="光伏"))
    assert again.id != renamed.id
    assert [(item.name, item.ontology_count) for item in await uow.read(ontology_scripts.list_domains, ws, "能")] == [
        ("能源", 1)
    ]


def _add_member(db, workspace_id: int, role: str) -> int:
    suffix = uuid.uuid4().hex[:12]
    user = UserRecord(email=f"onto-{role}-{suffix}@test.local", username=f"onto-{role}-{suffix}", password="x")
    db.add(user)
    db.flush()
    db.add(WorkspaceMemberRecord(workspace_id=workspace_id, user_id=user.id, role=role, joined_at=datetime.now(UTC)))
    db.flush()
    return user.id


async def test_manager_only_operations(env) -> None:
    """审批裁决、归属历史实例、发布只给工作区所有者和管理员（同参考项目 require_admin）；角色校验先于业务校验。"""
    uow, (owner_id, ws) = env
    member_id = await uow.write(_add_member, ws, "member")
    admin_id = await uow.write(_add_member, ws, "admin")
    created = await uow.write(ontology_scripts.create_ontology, ws, owner_id, OntologyCreateRequest(name="权限", domain="制造"))
    release_id = created.current_release_id
    calls = {
        "decide": lambda actor: runtime_actions.decide(uow, ws, created.id, 999_999, "approved", None, None, actor),
        "adopt": lambda actor: uow.write(runtime_scripts.adopt_legacy, ws, created.id, actor, release_id, 0, 0),
        "promote": lambda actor: ontology_actions.promote(
            uow, ws, created.id, release_id, actor, PromoteRequestValues(1, "x" * 64, None)
        ),
    }
    for name, call in calls.items():
        with pytest.raises(AgentException) as denied:
            await call(member_id)
        assert (denied.value.status_code, denied.value.code) == (403, "ontology_permission_denied"), name

    # 管理员越过角色校验，落到各自的业务校验上
    expected = {"decide": "action_log_not_found", "adopt": "legacy_projection_empty", "promote": "promotion_requires_draft"}
    for name, call in calls.items():
        with pytest.raises(AgentException) as passed:
            await call(admin_id)
        assert passed.value.code == expected[name], name


def _rule_action(name: str, object_type: str, config: dict) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "name": name,
        "display_name": name,
        "object_type_id": object_type,
        "parameters": [],
        "rules": [
            {"id": str(uuid.uuid4()), "type": config["type"], "name": name, "enabled": True, "order": 1, "config": config}
        ],
        "requires_approval": False,
    }


async def test_action_rule_fields(env) -> None:
    """同参考的三个动作规则字段：建关系的「源对象自身」、解除关系的条件、通知沿关系取收件人。"""
    uow, (user_id, ws) = env
    sites = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="sites.csv", data=SITES, name="sites", kind="raw", primary_key="site_id", write_mode="upsert"
    )
    devices = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="devices.csv", data=DEVICES, name="devices", kind="raw", primary_key="device_id", write_mode="upsert"
    )
    created = await uow.write(ontology_scripts.create_ontology, ws, user_id, OntologyCreateRequest(name="规则字段", domain="制造"))
    draft_id = (
        await uow.write(ontology_scripts.create_draft, ws, created.id, created.current_release_id, user_id, DraftCreateRequest())
    ).id
    workspace = await uow.read(workspace_scripts.read_version_workspace, ws, created.id, draft_id)
    structure = _structure(sites.id, devices.id)
    structure["sentinels"] = []
    device, located = structure["ids"]["device"], structure["ids"]["link"]
    peer = str(uuid.uuid4())
    structure["link_types"].append(
        {"id": peer, "name": "peer", "display_name": "备机", "source_object_type_id": device, "target_object_type_id": device,
         "cardinality": "many-to-many"}
    )
    actions = {
        "self_peer": _rule_action("self_peer", device, {"type": "create_link", "link_type_id": peer, "target_source": "source", "target_value": ""}),
        "self_site": _rule_action("self_site", device, {"type": "create_link", "link_type_id": located, "target_source": "source", "target_value": ""}),
        "drop_south": _rule_action("drop_south", device, {"type": "delete_link", "link_type_id": located, "condition": 'target.region == "south"'}),
        "notify_site": _rule_action(
            "notify_site", device,
            {"type": "notification", "channel": "internal", "recipient_source": "link", "recipient": "", "link_type_id": located,
             "recipient_property": "name", "message_template": "设备 {{device_id}}"},
        ),
    }
    structure["actions"].extend(actions.values())
    payload = WorkspaceSaveRequest(base_revision=workspace.revision, **{k: v for k, v in structure.items() if k != "ids"})
    await uow.write(workspace_scripts.save_version_workspace, ws, created.id, draft_id, payload)
    trial = await ontology_actions.run_trial(uow, ws, created.id, draft_id, user_id)
    assert trial.status == "passed", trial.result["errors"]
    impact = await uow.read(trial_scripts.read_impact, ws, created.id, draft_id)
    await ontology_actions.promote(uow, ws, created.id, draft_id, user_id, PromoteRequestValues(trial.id, impact["impact_hash"], None))

    async def key_of(device_id: str) -> str:
        page = await uow.read(runtime_scripts.read_object_page, ws, created.id, device, 1, 20, None, {"device_id": [device_id]}, None)
        return page["items"][0]["id"]

    async def run(name: str, key: str, dry_run: bool = False) -> dict:
        return await runtime_actions.run_action(uow, ws, created.id, actions[name]["id"], key, {}, dry_run, user_id)

    async def link_total(type_id: str) -> int:
        return (await uow.read(runtime_scripts.read_link_page, ws, created.id, type_id, 1, 20, None, {}))["total"]

    d1, d3 = await key_of("D1"), await key_of("D3")
    # 通知沿关系取收件人：D1 → S1 的 name；模拟执行也解析
    notified = await run("notify_site", d1, dry_run=True)
    assert notified["status"] == "validated", notified
    assert next(item for item in notified["effects"] if item["type"] == "notification")["recipient"] == "North Plant"
    # 源对象自身：关系两端都是 D1；关系目标端类型对不上时失败
    assert (await run("self_peer", d1))["status"] == "success" and await link_total(peer) == 1
    mismatch = await run("self_site", d1)
    assert mismatch["status"] == "failed" and mismatch["error_message"] == "目标实例类型不符合链接定义"
    # 解除关系的条件：只删另一端 region 为 south 的
    kept = await run("drop_south", d1)
    assert kept["status"] == "success" and kept["effects"][0]["old_value"] == 0
    dropped = await run("drop_south", d3)
    assert dropped["effects"][0]["old_value"] == 1 and await link_total(located) == 2
    # D3 已没有 located_at，沿关系取收件人失败，校验阶段就报
    orphan = await run("notify_site", d3, dry_run=True)
    assert orphan["status"] == "failed" and orphan["validation_errors"] == ["通知收件人链接不存在"]


def _pattern_sentinel(name: str, device: str, pattern: dict) -> dict:
    return {
        "id": str(uuid.uuid4()), "name": name, "display_name": name,
        "bindings": [{"alias": "d", "object_type_id": device}], "links": [], "condition": "",
        "pattern": {"stages": [{"alias": "d", "object_type_id": device}], **pattern}, "primary_alias": "d",
        "action_ids": [], "action_parameters": {}, "on_change": True, "on_schedule": False,
        "scan_interval_seconds": 300, "trigger_mode": "on_pattern", "muted": False, "enabled": True,
    }


async def test_pattern_aggregate_and_condition(env) -> None:
    """同参考的事件模式：窗口聚合在指标上穿阈值时完成一次；完成条件按命中快照求值，不成立的不算完成。"""
    uow, (user_id, ws) = env
    sites = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="sites.csv", data=SITES, name="sites", kind="raw", primary_key="site_id", write_mode="upsert"
    )
    devices = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="devices.csv", data=DEVICES, name="devices", kind="raw", primary_key="device_id", write_mode="upsert"
    )
    created = await uow.write(ontology_scripts.create_ontology, ws, user_id, OntologyCreateRequest(name="事件模式", domain="制造"))
    draft_id = (
        await uow.write(ontology_scripts.create_draft, ws, created.id, created.current_release_id, user_id, DraftCreateRequest())
    ).id
    workspace = await uow.read(workspace_scripts.read_version_workspace, ws, created.id, draft_id)
    structure = _structure(sites.id, devices.id)
    device = structure["ids"]["device"]
    burst = _pattern_sentinel(
        "burst", device, {"aggregate": {"property": "temperature", "function": "count", "window": 3600, "threshold": 2, "comparison": "gte"}}
    )
    hot = _pattern_sentinel("hot", device, {"condition": "d.temperature > 100"})
    structure["sentinels"] = [burst, hot]
    set_temp = {
        "id": str(uuid.uuid4()), "name": "set_temp", "display_name": "改温度", "object_type_id": device,
        "parameters": [{"id": str(uuid.uuid4()), "name": "value", "type": "number", "required": True}],
        "rules": [{"id": str(uuid.uuid4()), "type": "update_property", "name": "改温度", "enabled": True, "order": 1,
                   "config": {"type": "update_property", "target_property": "temperature", "value_source": "parameter", "value": "value"}}],
        "requires_approval": False,
    }
    structure["actions"].append(set_temp)
    payload = WorkspaceSaveRequest(base_revision=workspace.revision, **{k: v for k, v in structure.items() if k != "ids"})
    await uow.write(workspace_scripts.save_version_workspace, ws, created.id, draft_id, payload)
    trial = await ontology_actions.run_trial(uow, ws, created.id, draft_id, user_id)
    assert trial.status == "passed", trial.result["errors"]
    impact = await uow.read(trial_scripts.read_impact, ws, created.id, draft_id)
    await ontology_actions.promote(uow, ws, created.id, draft_id, user_id, PromoteRequestValues(trial.id, impact["impact_hash"], None))
    while await runtime_actions.process_outbox_batch(uow):
        pass

    async def key_of(device_id: str) -> str:
        page = await uow.read(runtime_scripts.read_object_page, ws, created.id, device, 1, 20, None, {"device_id": [device_id]}, None)
        return page["items"][0]["id"]

    async def set_and_settle(key: str, value: float) -> dict[str, dict]:
        """改一次温度，等评估跑完，返回两个哨兵这次的触发记录。"""
        before = {item["id"] for item in await uow.read(governance_scripts.read_firings, ws, created.id, None, 200)}
        assert (await runtime_actions.run_action(uow, ws, created.id, set_temp["id"], key, {"value": value}, False, user_id))["status"] == "success"
        while await runtime_actions.process_outbox_batch(uow):
            pass
        fresh = [item for item in await uow.read(governance_scripts.read_firings, ws, created.id, None, 200) if item["id"] not in before]
        return {name: next((item for item in fresh if item["sentinel_id"] == sentinel["id"]), {}) for name, sentinel in (("burst", burst), ("hot", hot))}

    d1, d2 = await key_of("D1"), await key_of("D2")
    first = await set_and_settle(d1, 120)
    # 完成条件成立（120 > 100）；窗口里只有 1 个样本，聚合未达阈值
    assert first["hot"]["status"] == "fired" and first["hot"]["match_count"] >= 1
    assert first["burst"].get("status") in (None, "no_match")
    second = await set_and_settle(d1, 130)
    # 窗口里有 2 个样本，上穿阈值，聚合完成一次
    assert second["burst"]["status"] == "fired" and second["burst"]["match_count"] == 1
    third = await set_and_settle(d1, 140)
    # 仍在阈值之上，不重复完成
    assert third["burst"].get("status") in (None, "no_match")
    cold = await set_and_settle(d2, 50)
    # 完成条件不成立（50 ≤ 100）
    assert cold["hot"]["status"] == "no_match"


async def test_agent_tools_query_run_and_semantic(env) -> None:
    """P6：本体工具只给自建 Agent，执行动作需要审批；工具在调用方的事务里读写。"""
    from types import SimpleNamespace

    from harness.adapters.tools.builtin.ontology import (
        OntologyDescribeTool,
        OntologyListTool,
        OntologyQueryTool,
        OntologyRunActionTool,
        OntologySemanticWriteTool,
    )
    from harness.adapters.tools.builtin_provider import builtin_tool_set

    uow, (user_id, ws) = env
    tools = builtin_tool_set()
    assert not tools.policy_for("OntologyQuery").can_call("lead")
    assert tools.policy_for("OntologyQuery").can_bind("user_agent")
    assert tools.policy_for("OntologyRunAction").requires_approval

    sites = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="sites.csv", data=SITES, name="sites", kind="raw", primary_key="site_id", write_mode="upsert"
    )
    devices = await dataset_actions.upload_dataset(
        uow, ws, user_id, filename="devices.csv", data=DEVICES, name="devices", kind="raw", primary_key="device_id", write_mode="upsert"
    )
    created = await uow.write(ontology_scripts.create_ontology, ws, user_id, OntologyCreateRequest(name="工具测试", domain="制造"))
    draft_id = (
        await uow.write(ontology_scripts.create_draft, ws, created.id, created.current_release_id, user_id, DraftCreateRequest())
    ).id
    workspace = await uow.read(workspace_scripts.read_version_workspace, ws, created.id, draft_id)
    structure = _structure(sites.id, devices.id)
    structure["sentinels"] = []
    payload = WorkspaceSaveRequest(base_revision=workspace.revision, **{k: v for k, v in structure.items() if k != "ids"})
    await uow.write(workspace_scripts.save_version_workspace, ws, created.id, draft_id, payload)
    ctx = SimpleNamespace(workspace_id=ws, user_id=user_id, session_id=None)

    async def write(script, /, *args, **kwargs):  # noqa: ANN001, ANN202
        return await uow.write(script, *args, **kwargs)

    async def read(script, /, *args, **kwargs):  # noqa: ANN001, ANN202
        return await uow.read(script, *args, **kwargs)

    tool_ctx = ToolContext(
        workspace_id=ws, user_id=user_id, session_id=None, write=write, read=read
    )

    async def call(tool, args):  # noqa: ANN001, ANN202
        return await tool.execute(args, tool_ctx)

    written = await call(
        OntologySemanticWriteTool(),
        {"ontology_id": created.id, "document_title": "设备运维", "document_md": "# 设备运维", "canvas": {
            "objects": [
                {"id": "o1", "name": "device", "display_name": "设备"},
                {"id": "o2", "name": "site", "display_name": "站点"},
            ],
            "behaviors": [{"id": "b1", "name": "mark_alert", "display_name": "标记告警"}],
        }},
    )
    assert '"semantic_revision": 1' in written.text
    semantic = await uow.read(workspace_scripts.read_version_semantic, ws, created.id, draft_id)
    assert semantic.semantic.document_title == "设备运维" and semantic.overview.canvas_counts["objects"] == 2

    trial = await ontology_actions.run_trial(uow, ws, created.id, draft_id, user_id)
    assert trial.status == "passed", trial.result["errors"]
    impact = await uow.read(trial_scripts.read_impact, ws, created.id, draft_id)
    release = await ontology_actions.promote(
        uow, ws, created.id, draft_id, user_id, PromoteRequestValues(trial.id, impact["impact_hash"], None)
    )

    # 业务模型（同参考取最近更新的那一份）：发布带着画布；之后写进较早草稿的新画布，即使最新草稿里有从发布带来的旧画布也取新的
    model = await uow.read(workspace_scripts.read_business_model, ws, created.id)
    assert [item["id"] for item in model.canvas["objects"]] == ["o1", "o2"]
    older = await uow.write(ontology_scripts.create_draft, ws, created.id, release.id, user_id, DraftCreateRequest())
    newer = await uow.write(ontology_scripts.create_draft, ws, created.id, release.id, user_id, DraftCreateRequest())
    assert (await uow.read(workspace_scripts.read_version_semantic, ws, created.id, newer.id)).overview.canvas_counts["objects"] == 2
    await uow.write(
        workspace_scripts.write_semantic, ws, created.id, older.id, "设备运维", "# 设备运维 v2",
        {"objects": [{"id": "o3", "name": "pump", "display_name": "泵"}]}, None,
    )
    model = await uow.read(workspace_scripts.read_business_model, ws, created.id)
    assert [item["id"] for item in model.canvas["objects"]] == ["o3"] and model.version == 2
    for draft in (older, newer):
        await uow.write(ontology_scripts.delete_draft, ws, created.id, draft.id)

    listed = await call(OntologyListTool(), {})
    assert "工具测试" in listed.text
    described = await call(OntologyDescribeTool(), {"ontology_id": created.id})
    assert "mark_alert" in described.text
    queried = await call(OntologyQueryTool(), {"ontology_id": created.id, "object_type": "device", "filters": {"device_id": ["D2"]}})
    assert '"total": 1' in queried.text
    key = json.loads(queried.text)["items"][0]["id"]
    ran = await call(
        OntologyRunActionTool(), {"ontology_id": created.id, "action": "mark_alert", "target_instance_id": key, "parameters": {"level": "hot"}}
    )
    assert '"status": "success"' in ran.text
    missing = await call(OntologyRunActionTool(), {"ontology_id": created.id, "action": "nope", "parameters": {}})
    assert missing.is_error if hasattr(missing, "is_error") else "不存在" in missing.text
    logs = await uow.read(governance_scripts.read_action_logs, ws, created.id, 5)
    assert logs[0]["trigger_source"] == "assistant"
