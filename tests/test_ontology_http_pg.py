"""本体接口的 HTTP 冒烟测试（真实 PostgreSQL）：经 FastAPI 路由、参数解析、响应模型校验与错误外壳走一遍主流程。

鉴权依赖替换为测试用户与工作区，工作单元网关替换为共享连接的夹具网关；用例结束整体回滚。
"""

import json

import httpx
import pytest

from api.deps import get_current_active_user, get_current_workspace_id, get_uow
from main import create_app
from tests.test_ontology_flow_pg import DEVICES, SITES, _structure, env  # noqa: F401

pytestmark = pytest.mark.anyio


@pytest.fixture
async def client(env):  # noqa: F811  复用 test_ontology_flow_pg 的 env 夹具
    uow, (user_id, ws) = env
    app = create_app()

    class _User:
        id = user_id
        is_deleted = False
        suspended = False

    async def _uow():
        return uow

    app.dependency_overrides[get_uow] = _uow
    app.dependency_overrides[get_current_active_user] = lambda: _User()
    app.dependency_overrides[get_current_workspace_id] = lambda: ws
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        yield http


def _data(response: httpx.Response):
    body = response.json()
    assert response.status_code == 200, body
    assert body["error"] is None
    return body["data"]


async def test_ontology_http_flow(client: httpx.AsyncClient) -> None:
    sites = _data(
        await client.post(
            "/api/datasets",
            data={"name": "sites", "kind": "raw", "primary_key": "site_id"},
            files={"file": ("sites.csv", SITES, "text/csv")},
        )
    )
    devices = _data(
        await client.post(
            "/api/datasets",
            data={"name": "devices", "kind": "raw", "primary_key": "device_id"},
            files={"file": ("devices.csv", DEVICES, "text/csv")},
        )
    )
    assert _data(await client.get("/api/datasets"))["total"] == 2
    assert _data(await client.get(f"/api/datasets/{devices['id']}/preview?limit=2"))["total_rows"] == 3
    assert _data(await client.get(f"/api/datasets/{devices['id']}/schema"))["columns"]
    assert _data(await client.get("/api/datasets/curated")) == []
    assert _data(await client.get("/api/pipelines")) == []

    created = _data(await client.post("/api/ontologies", json={"name": "HTTP 本体", "domain": "制造"}))
    ontology_id = created["id"]
    conflict = await client.post("/api/ontologies", json={"name": "HTTP 本体", "domain": "制造"})
    assert conflict.status_code == 409 and conflict.json()["error"]["code"] == "ontology_name_conflict"
    assert _data(await client.get("/api/ontologies?page=1&page_size=11"))["total"] == 1
    assert [item["name"] for item in _data(await client.get("/api/ontology-domains"))] == ["制造"]
    assert created["current_release_version"] == "v0"
    tree = _data(await client.get(f"/api/ontologies/{ontology_id}/version-tree"))
    assert [item["version_number"] for item in tree["versions"]] == ["v0"]
    draft = _data(await client.post(f"/api/ontologies/{ontology_id}/versions/{tree['current_release_id']}/drafts"))
    assert draft["version_number"] == "v0.1"
    draft_id = draft["id"]
    workspace = _data(await client.get(f"/api/ontologies/{ontology_id}/versions/{draft_id}/workspace"))
    structure = _structure(sites["id"], devices["id"])
    body = {"base_revision": workspace["revision"], **{k: v for k, v in structure.items() if k != "ids"}}
    _data(await client.put(f"/api/ontologies/{ontology_id}/versions/{draft_id}/workspace", json=body))
    stale = await client.put(f"/api/ontologies/{ontology_id}/versions/{draft_id}/workspace", json=body)
    assert stale.status_code == 409 and stale.json()["error"]["code"] == "conflict"
    assert stale.json()["error"]["details"]["current_revision"]
    # 强制覆盖（同参考）：base_revision 显式给 null 时跳过版本比对；不给这个字段仍是参数错误
    save_url = f"/api/ontologies/{ontology_id}/versions/{draft_id}/workspace"
    forced = _data(await client.put(save_url, json={**body, "base_revision": None}))
    assert forced["revision"] != stale.json()["error"]["details"]["current_revision"]
    missing = await client.put(save_url, json={k: v for k, v in body.items() if k != "base_revision"})
    assert missing.status_code == 422

    assert _data(await client.post(f"/api/ontologies/{ontology_id}/versions/{draft_id}/trial-preflight"))["ok"]
    trial = _data(await client.post(f"/api/ontologies/{ontology_id}/versions/{draft_id}/trial-runs"))
    assert trial["status"] == "passed"
    impact = _data(await client.get(f"/api/ontologies/{ontology_id}/versions/{draft_id}/impact"))
    release = _data(
        await client.post(
            f"/api/ontologies/{ontology_id}/versions/{draft_id}/promote",
            json={"trial_run_id": trial["id"], "impact_hash": impact["impact_hash"]},
        )
    )
    assert release["version_number"] == "v1"
    adopt = await client.post(
        f"/api/ontologies/{ontology_id}/instances/adopt-legacy",
        json={"expected_release_id": release["id"], "expected_object_instances": 0, "expected_link_instances": 0},
    )
    assert adopt.status_code == 409 and adopt.json()["error"]["code"] == "legacy_projection_empty"

    assert _data(await client.get(f"/api/ontologies/{ontology_id}/overview"))["data"]["instances"] == 5
    assert _data(await client.get(f"/api/ontologies/{ontology_id}/runtime-summary?start=2026-11-01&end=2026-11-07"))
    filters = json.dumps({"device_id": ["D1"]})
    page = _data(
        await client.get(
            f"/api/ontologies/{ontology_id}/instances/objects",
            params={"object_type_id": structure["ids"]["device"], "filters": filters},
        )
    )
    assert page["total"] == 1 and page["items"][0]["primary_key_value"] == "D1"
    assert _data(await client.get(f"/api/ontologies/{ontology_id}/instances/catalog"))["object_types"]
    for path in ("sentinels", "sentinel-firings", "facts/recent", "action-logs", "pending-actions", "autonomy", "dynamic-sentinels"):
        assert isinstance(_data(await client.get(f"/api/ontologies/{ontology_id}/{path}")), list)
    [sentinel] = _data(await client.get(f"/api/ontologies/{ontology_id}/sentinels"))
    state_url = f"/api/ontologies/{ontology_id}/sentinels/{sentinel['id']}/operational-state"
    state = {"muted": True, "expected_release_id": release["id"], "expected_generation": sentinel["enable_generation"]}
    assert _data(await client.patch(state_url, json=state))["status"] == "shadow"
    stale = await client.patch(state_url, json={**state, "expected_release_id": tree["current_release_id"]})
    assert stale.status_code == 409 and stale.json()["error"]["code"] == "release_context_changed"
    assert _data(await client.patch(state_url, json={**state, "muted": False}))["status"] == "online"
    assert _data(await client.post(f"/api/ontologies/{ontology_id}/sentinels/run"))["evaluated"] == 1
    replay = _data(await client.get(f"/api/ontologies/{ontology_id}/instances/{page['items'][0]['id']}/as-of", params={"t": "2999-01-01T00:00:00Z"}))
    assert replay["exists"] and replay["properties"]["device_id"] == "D1" and replay["total_facts"] > 0
    bad_time = await client.get(f"/api/ontologies/{ontology_id}/instances/{page['items'][0]['id']}/as-of", params={"t": "昨天"})
    assert bad_time.status_code == 422
    metrics = _data(await client.get(f"/api/ontologies/{ontology_id}/object-types/{structure['ids']['device']}/aggregates"))
    assert [item["name"] for item in metrics] == ["avg_temperature"] and metrics[0]["success"]
    notices = _data(await client.get(f"/api/ontologies/{ontology_id}/sentinels/notifications"))
    assert notices and notices[0]["channel"] == "internal" and notices[0]["status"] == "delivered"
    cdc = _data(await client.get(f"/api/ontologies/{ontology_id}/sentinels/cdc-status"))
    assert cdc["scope"] == "current_release" and cdc["release_id"] == release["id"] and "pending" in cdc["durable"]
    assert _data(await client.get(f"/api/ontologies/{ontology_id}/current-release/workspace"))["is_current_release"]
    network = _data(await client.get(f"/api/ontology-network/graph?ontology_ids={ontology_id}&level=2"))
    assert network["meta"]["node_count"] == 7
    detail_url = f"/api/ontology-network/{ontology_id}/instances/{page['items'][0]['id']}"
    assert _data(await client.get(detail_url, params={"release_id": release["id"]}))["id"] == page["items"][0]["id"]
    moved = await client.get(detail_url, params={"release_id": tree["current_release_id"]})
    assert moved.status_code == 409 and moved.json()["error"]["code"] == "release_context_changed"
    assert _data(await client.get("/api/ontology-network/overview"))[0]["published"]
    assert _data(await client.get("/api/ontology-network/overview", params={"fresh": "true"}))[0]["published"]
    fresh_graph = _data(
        await client.get("/api/ontology-network/graph", params={"ontology_ids": str(ontology_id), "level": 2, "fresh": "true"})
    )
    assert fresh_graph["meta"]["node_count"] == 7
    too_many = await client.get("/api/ontology-network/graph", params={"ontology_ids": ",".join(str(item) for item in range(1, 14))})
    assert too_many.status_code == 422 and too_many.json()["error"]["code"] == "validation_failed"
    assert too_many.json()["error"]["message"] == "一次最多同时查看 12 个本体"

    run = _data(
        await client.post(
            f"/api/ontologies/{ontology_id}/actions/{structure['ids']['action']}/run",
            json={"target_instance_id": page["items"][0]["id"], "parameters": {"level": "x"}, "dry_run": True},
        )
    )
    assert run["status"] == "validated"
    stat = _data(
        await client.put(
            f"/api/ontologies/{ontology_id}/actions/{structure['ids']['action']}/autonomy", json={"level": "L1"}
        )
    )
    assert stat["level"] == "L1"

    skill = await client.get(f"/api/ontologies/{ontology_id}/sentinels/{structure['ids']['sentinel']}/skill")
    assert skill.status_code == 200 and skill.headers["content-type"] == "application/zip"
    assert "filename*=UTF-8''" in skill.headers["content-disposition"]
    graph = await client.get(f"/api/ontologies/{ontology_id}/graph")
    assert graph.status_code == 503 and graph.json()["error"]["code"] == "neo4j_unavailable"
    missing = await client.get("/api/ontologies/999999999")
    assert missing.status_code == 404 and missing.json()["error"]["code"] == "ontology_not_found"

    exported = _data(await client.get(f"/api/ontologies/{ontology_id}/export"))
    imported = _data(await client.post("/api/ontologies/import", json=exported))
    assert imported["version"]["version_number"] == "v0"
    removed = _data(await client.delete(f"/api/ontologies/{ontology_id}"))
    assert removed == {"deleted": True}


async def test_domain_http_crud(client: httpx.AsyncClient) -> None:
    created = _data(await client.post("/api/ontology-domains", json={"name": "能源", "description": "场站"}))
    assert created["ontology_count"] == 0
    blank = await client.post("/api/ontology-domains", json={"name": "   "})
    assert blank.status_code == 422
    duplicate = await client.post("/api/ontology-domains", json={"name": "能源"})
    assert duplicate.status_code == 409 and duplicate.json()["error"]["code"] == "domain_name_conflict"

    ontology = _data(await client.post("/api/ontologies", json={"name": "电站", "domain": "能源"}))
    renamed = _data(await client.put(f"/api/ontology-domains/{created['id']}", json={"name": "电力"}))
    assert renamed["name"] == "电力" and renamed["description"] == "场站" and renamed["ontology_count"] == 1
    assert _data(await client.get(f"/api/ontologies/{ontology['id']}"))["domain"] == "电力"

    in_use = await client.delete(f"/api/ontology-domains/{created['id']}")
    assert in_use.status_code == 409 and in_use.json()["error"]["code"] == "domain_in_use"
    assert in_use.json()["error"]["details"] == {"ontology_count": 1}
    missing = await client.put("/api/ontology-domains/999999999", json={"description": "x"})
    assert missing.status_code == 404 and missing.json()["error"]["code"] == "domain_not_found"

    _data(await client.delete(f"/api/ontologies/{ontology['id']}"))
    assert _data(await client.delete(f"/api/ontology-domains/{created['id']}")) == {"deleted": True}
    assert _data(await client.get("/api/ontology-domains")) == []
