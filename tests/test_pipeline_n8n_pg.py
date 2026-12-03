"""数据流水线 D3b 的测试：n8n 引擎与文件资产（docs/data-integration-design.html N1～N4）。

本机没有部署 n8n，用 httpx.MockTransport 模拟 n8n 公共 API 与 webhook：webhook 处理里经文件网关真实上传附件，
覆盖新建骨架、试运行（临时激活、按 run_id 关联、取数、附件规范化）、校验、发布、漂移拒绝、启停、克隆、归档。
"""

import copy
import io
import json
from typing import Any

import httpx
import pytest

from core import object_storage
from core.config import settings
from core.errors import AgentException
from dataset.assets import actions as asset_actions
from dataset.assets import service as asset_scripts
from dataset.pipeline import actions as pipeline_actions
from dataset.pipeline import n8n_contract as wf
from dataset.pipeline import service as pipeline_scripts
from dataset.pipeline.n8n import actions as n8n_actions
from dataset.pipeline.schemas import PipelineUpdate
from tests.test_ontology_flow_pg import env  # noqa: F401

pytestmark = pytest.mark.anyio

DEFS = [
    {
        "source_key": "id",
        "field_key": "id",
        "field_name": "编号",
        "field_type": "integer",
        "is_primary_key": True,
        "nullable": False,
    },
    {
        "source_key": "name",
        "field_key": "name",
        "field_name": "名称",
        "field_type": "string",
        "is_primary_key": False,
        "nullable": True,
    },
    {
        "source_key": "report",
        "field_key": "report",
        "field_name": "附件",
        "field_type": "json",
        "is_primary_key": False,
        "nullable": True,
    },
]


# ------------------------------------------------------------------ 纯逻辑


def test_managed_contract() -> None:
    path = wf.webhook_path("订单 Orders")
    assert path.startswith("ob-orders-") and len(path.rsplit("-", 1)[1]) == 32
    skeleton = wf.skeleton("x", path)
    contract = wf.validate_managed(skeleton)
    assert contract["webhook_path"] == path and contract["output_node_name"] == "输出"

    def broken(mutate) -> str:
        data = copy.deepcopy(skeleton)
        mutate(data)
        with pytest.raises(wf.N8nContractError) as error:
            wf.validate_managed(data)
        return str(error.value)

    assert broken(lambda d: d["nodes"][0]["parameters"].update(httpMethod="GET")).startswith(
        "平台固定以 POST"
    )
    assert broken(lambda d: d["nodes"][0]["parameters"].update(path="ob-short")).startswith(
        "Webhook path 必须以至少 128 bit"
    )
    assert broken(
        lambda d: d["nodes"][0]["parameters"].update(responseMode="onReceived")
    ).startswith("Webhook responseMode")
    assert broken(lambda d: d.update(connections={})).startswith(
        "托管执行流只能有唯一 Webhook 根节点"
    )
    assert "禁止已启用的 scheduleTrigger" in broken(
        lambda d: d["nodes"].append(
            {"id": "t", "name": "定时", "type": "n8n-nodes-base.scheduleTrigger"}
        )
    )
    clone = wf.clone_payload(skeleton, "副本")
    assert wf.find_webhook_path(clone) != path and clone["name"] == "副本"


def test_extract_rows_and_evidence() -> None:
    execution = {
        "id": "9",
        "status": "success",
        "data": {
            "resultData": {
                "lastNodeExecuted": "输出",
                "runData": {"输出": [{"data": {"main": [[{"json": {"a": 1}}, 2]]}}]},
            }
        },
    }
    rows, meta = wf.extract_rows(execution, "输出", 10)
    assert rows == [{"a": 1}, {"value": 2}] and meta["execution_id"] == "9"
    with pytest.raises(wf.N8nContractError, match="与发布契约输出节点「别的」不一致"):
        wf.extract_rows(execution, "别的", 10)
    failed = {
        **execution,
        "status": "error",
        "data": {"resultData": {"error": {"message": "炸了", "node": {"name": "HTTP"}}}},
    }
    with pytest.raises(wf.N8nContractError, match="n8n 执行未成功：炸了（节点 HTTP）"):
        wf.extract_rows(failed, "输出", 10)
    workflow = {**wf.skeleton("x", wf.webhook_path("x")), "versionId": "v1", "updatedAt": "t1"}
    evidence = wf.evidence(workflow, context="预览")
    assert (
        wf.require_evidence(evidence, workflow, context="发布前")["revision"]["versionId"] == "v1"
    )
    with pytest.raises(wf.N8nContractError, match="发生漂移（versionId）"):
        wf.require_evidence(evidence, {**workflow, "versionId": "v2"}, context="发布前")
    assert wf.strip_control_keys({"a": 1, "file_gateway": {"token": "t"}}) == {"a": 1}


# ------------------------------------------------------------------ 假 n8n


class FakeN8n:
    def __init__(self, uow) -> None:
        self.uow = uow
        self.workflows: dict[str, dict[str, Any]] = {}
        self.executions: dict[str, dict[str, Any]] = {}
        self.sequence = 0
        self.items: list[dict[str, Any]] = [
            {"json": {"id": 1, "name": "A"}},
            {"json": {"id": 2, "name": "B"}},
        ]
        self.upload = False
        self.echo_execution_id = True

    def _next(self) -> str:
        self.sequence += 1
        return str(self.sequence)

    def bump(self, workflow_id: str) -> None:
        """模拟有人在 n8n 里改了编排。"""
        workflow = self.workflows[workflow_id]
        workflow["versionId"] = f"v{self._next()}"
        workflow["nodes"][1]["parameters"] = {"changed": True}

    async def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method
        if path.startswith("/webhook/"):
            return await self._webhook(
                path.removeprefix("/webhook/"), json.loads(request.content or b"{}")
            )
        parts = path.removeprefix("/api/v1/").split("/")
        if parts[0] == "workflows":
            if method == "POST" and len(parts) == 1:
                workflow_id = self._next()
                body = json.loads(request.content)
                self.workflows[workflow_id] = {
                    **body,
                    "id": workflow_id,
                    "active": False,
                    "versionId": f"v{self._next()}",
                    "updatedAt": "2026-12-02T00:00:00Z",
                }
                return httpx.Response(200, json=self.workflows[workflow_id])
            workflow = self.workflows.get(parts[1])
            if workflow is None:
                return httpx.Response(404, json={"message": "not found"})
            if method == "DELETE":
                del self.workflows[parts[1]]
                return httpx.Response(200, json={})
            if len(parts) == 3 and parts[2] in {"activate", "deactivate"}:
                workflow["active"] = parts[2] == "activate"
                workflow["activeVersionId"] = workflow["versionId"] if workflow["active"] else None
                return httpx.Response(200, json=workflow)
            return httpx.Response(200, json=copy.deepcopy(workflow))
        if parts[0] == "executions":
            if len(parts) == 1:
                workflow_id = request.url.params.get("workflowId")
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {"id": key}
                            for key, item in self.executions.items()
                            if item["workflowId"] == workflow_id
                        ]
                    },
                )
            return httpx.Response(200, json=self.executions[parts[1]])
        return httpx.Response(404)

    async def _webhook(self, path: str, body: dict[str, Any]) -> httpx.Response:
        workflow = next(
            (item for item in self.workflows.values() if wf.find_webhook_path(item) == path), None
        )
        if workflow is None or not workflow.get("active"):
            return httpx.Response(404, json={"message": "webhook not registered"})
        items = copy.deepcopy(self.items)
        gateway = body.get("file_gateway")
        if self.upload and gateway:
            refs = []
            for key in ("keep", "drop"):
                ref = await asset_actions.upload(
                    self.uow,
                    f"Bearer {gateway['token']}",
                    filename=f"{key}.csv",
                    content_type="text/csv",
                    data=f"a,b\n{key},1\n".encode(),
                    idempotency_key=key,
                )
                refs.append(ref)
            items[0]["json"]["report"] = {"$type": "file_ref", "id": refs[0]["id"]}
        execution_id = self._next()
        self.executions[execution_id] = {
            "id": execution_id,
            "workflowId": workflow["id"],
            "status": "success",
            "data": {
                "resultData": {
                    "lastNodeExecuted": "输出",
                    "runData": {
                        "Webhook": [{"data": {"main": [[{"json": {"body": body}}]]}}],
                        "输出": [{"data": {"main": [items]}}],
                    },
                }
            },
        }
        return httpx.Response(
            200, json={"executionId": execution_id} if self.echo_execution_id else {}
        )


class _Store:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    async def put(self, key: str, data: bytes, content_type: str = "") -> None:
        self.objects[key] = data

    async def get(self, key: str) -> bytes:
        if key not in self.objects:
            raise object_storage.ObjectStorageUnavailable("missing")
        return self.objects[key]

    async def remove(self, key: str) -> None:
        self.objects.pop(key, None)

    async def remove_prefix(self, prefix: str) -> None:
        for key in [key for key in self.objects if key.startswith(prefix)]:
            del self.objects[key]


@pytest.fixture
def n8n(env, monkeypatch: pytest.MonkeyPatch):  # noqa: F811
    uow, _ = env
    fake = FakeN8n(uow)
    store = _Store()
    transport = httpx.MockTransport(fake.handler)
    monkeypatch.setattr(settings, "n8n_api_url", "http://n8n.test")
    monkeypatch.setattr(settings, "n8n_api_key", "key")
    monkeypatch.setattr(settings, "n8n_wait_seconds", 5)
    monkeypatch.setattr(
        settings, "pipeline_file_gateway_url", "http://agentos.test/api/file-transfer/upload"
    )
    monkeypatch.setattr(n8n_actions, "_POLL_SECONDS", 0)
    monkeypatch.setattr(n8n_actions, "_ACTIVATE_SETTLE_SECONDS", 0)
    monkeypatch.setattr(
        n8n_actions,
        "client",
        lambda: n8n_actions.N8nClient("http://n8n.test", "key", timeout=5, transport=transport),
    )
    monkeypatch.setattr(object_storage, "put_object", store.put)
    monkeypatch.setattr(object_storage, "get_object", store.get)
    monkeypatch.setattr(object_storage, "remove_object", store.remove)
    monkeypatch.setattr(object_storage, "remove_prefix", store.remove_prefix)
    return fake, store


async def _published(uow, ws: int, user_id: int, fake: FakeN8n, name: str, enable: bool = False):
    record = await pipeline_actions.bootstrap(uow, ws, user_id, name, "说明")
    pid = record["pipelineId"]
    dry = await pipeline_actions.dry_run(uow, ws, user_id, pid, 100)
    await pipeline_actions.validate_definitions(uow, ws, user_id, pid, dry.dry_run_id, DEFS[:2])
    await uow.write(
        pipeline_scripts.update_pipeline,
        ws,
        user_id,
        pid,
        PipelineUpdate(column_definitions=DEFS[:2]),
    )
    return pid, await pipeline_actions.publish(uow, ws, user_id, pid, enable)


async def test_n8n_pipeline_lifecycle(env, n8n) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    fake, store = n8n
    record = await pipeline_actions.bootstrap(uow, ws, user_id, "订单同步", "从 ERP 拉订单")
    pid = record["pipelineId"]
    workflow_id = record["n8nWorkflowId"]
    assert (
        record["status"] == "draft"
        and not record["active"]
        and record["summary"]["node_count"] == 2
    )
    assert fake.workflows[workflow_id]["active"] is False
    with pytest.raises(AgentException) as dup:
        await pipeline_actions.bootstrap(uow, ws, user_id, "订单同步", "")
    assert dup.value.message == "已存在同名受管流水线「订单同步」，请换一个名称。"
    item = await uow.read(pipeline_scripts.read_pipeline, ws, pid)
    assert item.engine == "n8n" and item.domain == "智能编排"
    assert item.definition["n8n"]["workflow_id"] == workflow_id

    # 试运行：临时激活后恢复停用；附件经文件网关上传，被引用的规范化并保留，没引用的删除。
    fake.upload = True
    dry = await pipeline_actions.dry_run(uow, ws, user_id, pid, 100)
    assert fake.workflows[workflow_id]["active"] is False
    assert dry.engine == "n8n" and dry.rows_out == 2
    report = dry.outputs[0].sample[0]["report"]
    assert report["$type"] == "file_ref" and report["name"] == "keep.csv"
    assert report["download_url"] == f"/api/file-assets/{report['id']}/download"
    assert report["share_url"].startswith("/api/public/file-assets/")
    file_keys = [key for key in store.objects if key.startswith("file-assets/")]
    assert len(file_keys) == 1 and file_keys[0].endswith(f"{report['id']}.csv")
    staged = json.loads(store.objects[f"dry-runs/{pid}/{dry.dry_run_id}.json"])
    assert staged["engine_meta"]["workflow_evidence"]["revision"]["versionId"]
    webhook_body = fake.executions[str(fake.sequence)]["data"]["resultData"]["runData"]["Webhook"][
        0
    ]["data"]["main"][0][0]["json"]["body"]
    assert webhook_body["source"] == "agentos-dry-run" and webhook_body["run_id"] == dry.dry_run_id
    assert webhook_body["file_gateway"]["purpose"] == "preview"

    # 没有字段契约时 n8n 不能通过校验；有契约通过后发布，不启用则远端停用。
    empty = await pipeline_actions.validate_definitions(uow, ws, user_id, pid, dry.dry_run_id, [])
    assert not empty.valid and empty.errors[0].message.startswith(
        "n8n 流水线发布前必须定义至少一个输出字段"
    )
    good = await pipeline_actions.validate_definitions(uow, ws, user_id, pid, dry.dry_run_id, DEFS)
    assert good.valid
    await uow.write(
        pipeline_scripts.update_pipeline, ws, user_id, pid, PipelineUpdate(column_definitions=DEFS)
    )
    published = await pipeline_actions.publish(uow, ws, user_id, pid, False)
    assert published.status == "published" and not published.enabled
    assert fake.workflows[workflow_id]["active"] is False
    released = await uow.read(pipeline_scripts.read_pipeline, ws, pid)
    assert released.definition["n8n"]["managed_contract"]["output_node_name"] == "输出"
    assert (
        released.definition["n8n"]["revision"]["versionId"]
        == fake.workflows[workflow_id]["versionId"]
    )

    # 启用与停用同步远端；已发布的试运行核对版本并临时激活。
    enabled = await pipeline_actions.set_enabled(uow, ws, user_id, pid, True)
    assert enabled.enabled and fake.workflows[workflow_id]["active"] is True
    disabled = await pipeline_actions.set_enabled(uow, ws, user_id, pid, False)
    assert not disabled.enabled and fake.workflows[workflow_id]["active"] is False
    fake.upload = False
    fake.echo_execution_id = False
    again = await pipeline_actions.dry_run(uow, ws, user_id, pid, 100)
    assert again.rows_out == 2 and fake.workflows[workflow_id]["active"] is False
    fake.bump(workflow_id)
    with pytest.raises(AgentException) as drifted:
        await pipeline_actions.dry_run(uow, ws, user_id, pid, 100)
    assert "发布后发生版本漂移" in drifted.value.message
    with pytest.raises(AgentException) as no_enable:
        await pipeline_actions.set_enabled(uow, ws, user_id, pid, True)
    assert (
        "发布后发生版本漂移" in no_enable.value.message
        and not fake.workflows[workflow_id]["active"]
    )

    # 克隆在 n8n 复制工作流并换新 webhook 路径；归档停用远端。
    clone = await pipeline_actions.clone(uow, ws, user_id, pid)
    clone_wf = clone.definition["n8n"]["workflow_id"]
    assert clone.name == "订单同步_复制" and clone.status == "draft" and clone_wf != workflow_id
    assert wf.find_webhook_path(fake.workflows[clone_wf]) != wf.find_webhook_path(
        fake.workflows[workflow_id]
    )
    fake.workflows[clone_wf]["active"] = True
    archived = await pipeline_actions.archive(uow, ws, user_id, clone.id)
    assert archived.status == "archived" and fake.workflows[clone_wf]["active"] is False


async def test_n8n_drift_rejects_publish(env, n8n) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    fake, _ = n8n
    record = await pipeline_actions.bootstrap(uow, ws, user_id, "漂移检查", "")
    pid, workflow_id = record["pipelineId"], record["n8nWorkflowId"]
    dry = await pipeline_actions.dry_run(uow, ws, user_id, pid, 100)
    await pipeline_actions.validate_definitions(uow, ws, user_id, pid, dry.dry_run_id, DEFS[:2])
    await uow.write(
        pipeline_scripts.update_pipeline,
        ws,
        user_id,
        pid,
        PipelineUpdate(column_definitions=DEFS[:2]),
    )
    fake.bump(workflow_id)
    with pytest.raises(AgentException) as drift:
        await pipeline_actions.publish(uow, ws, user_id, pid, True)
    assert "检测到 n8n 工作流在试跑校验后发生漂移" in drift.value.message
    assert fake.workflows[workflow_id]["active"] is False
    with pytest.raises(AgentException) as invalidated:
        await pipeline_actions.publish(uow, ws, user_id, pid, True)
    assert invalidated.value.message.startswith("发布前必须完成最近一次执行预览")

    # 已发布且启用：远端激活。
    other, result = await _published(uow, ws, user_id, fake, "直接启用", enable=True)
    other_wf = (await uow.read(pipeline_scripts.read_pipeline, ws, other)).definition["n8n"][
        "workflow_id"
    ]
    assert result.enabled and fake.workflows[other_wf]["active"] is True


async def test_n8n_unavailable(env, monkeypatch) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    monkeypatch.setattr(settings, "n8n_api_url", "")
    with pytest.raises(AgentException) as missing:
        await pipeline_actions.bootstrap(uow, ws, user_id, "无 n8n", "")
    assert "AGENTOS_N8N_API_URL" in missing.value.message
    status = await pipeline_actions.steward_status(uow, ws)
    assert status.n8n.configured is False and status.n8n.reachable is None


async def test_file_assets(env, n8n) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    _, store = n8n
    record = await pipeline_actions.bootstrap(uow, ws, user_id, "附件", "")
    pid, workflow_id = record["pipelineId"], record["n8nWorkflowId"]
    scope = asset_scripts.UploadScope(ws, pid, workflow_id, "inv-1", "preview", user_id)
    token = asset_actions.issue_upload_token(scope)

    with pytest.raises(AgentException) as missing:
        await asset_actions.upload(
            uow, None, filename="a.csv", content_type="", data=b"x", idempotency_key="k"
        )
    assert missing.value.status_code == 401 and missing.value.message == "缺少文件上传令牌"
    with pytest.raises(AgentException) as bad:
        await asset_actions.upload(
            uow, "Bearer nope", filename="a.csv", content_type="", data=b"x", idempotency_key="k"
        )
    assert bad.value.message == "文件上传令牌无效或已过期"
    with pytest.raises(AgentException) as ext:
        await asset_actions.upload(
            uow,
            f"Bearer {token}",
            filename="a.exe",
            content_type="",
            data=b"x",
            idempotency_key="k",
        )
    assert ext.value.message.startswith("不允许上传 .exe 文件")
    with pytest.raises(AgentException) as empty:
        await asset_actions.upload(
            uow, f"Bearer {token}", filename="a.csv", content_type="", data=b"", idempotency_key="k"
        )
    assert empty.value.message == "不能上传空文件"
    ref = await asset_actions.upload(
        uow,
        f"Bearer {token}",
        filename="a.csv",
        content_type="text/csv",
        data=b"a\n1\n",
        idempotency_key="k",
    )
    again = await asset_actions.upload(
        uow,
        f"Bearer {token}",
        filename="a.csv",
        content_type="text/csv",
        data=b"a\n1\n",
        idempotency_key="k",
    )
    assert again["id"] == ref["id"] and ref["share_url"] is None
    with pytest.raises(AgentException) as conflict:
        await asset_actions.upload(
            uow,
            f"Bearer {token}",
            filename="a.csv",
            content_type="",
            data=b"other",
            idempotency_key="k",
        )
    assert conflict.value.message == "同一 idempotency_key 已用于不同文件"

    content, view = await asset_actions.download(uow, ws, ref["id"])
    assert content == b"a\n1\n" and view.name == "a.csv"
    shared = await asset_actions.share(uow, ws, user_id, ref["id"], False)
    assert (
        shared["enabled"]
        and shared["permanent"]
        and shared["share_url"].startswith("/api/public/file-assets/")
    )
    same = await asset_actions.share(uow, ws, user_id, ref["id"], False)
    assert same["token"] == shared["token"]
    public, _ = await asset_actions.public_download(uow, shared["token"])
    assert public == b"a\n1\n"
    await uow.write(asset_scripts.revoke_file_share, ws, user_id, ref["id"])
    with pytest.raises(AgentException) as revoked:
        await asset_actions.public_download(uow, shared["token"])
    assert revoked.value.message == "分享附件不存在或已失效"

    # 过期清理：没被引用、已过期的预览附件删除对象。
    expiring = await asset_actions.upload(
        uow, f"Bearer {token}", filename="b.csv", content_type="", data=b"b", idempotency_key="k2"
    )

    def _expire(db, asset_id):
        from datetime import UTC, datetime, timedelta

        from dataset.assets.repository import FileAssetRepository

        FileAssetRepository(db).get(asset_id).expires_at = datetime.now(UTC) - timedelta(minutes=1)

    await uow.write(_expire, expiring["id"])
    assert await asset_actions.cleanup_once(uow) == 1
    assert not any(key.endswith(f"{expiring['id']}.csv") for key in store.objects)
    with pytest.raises(AgentException) as gone:
        await asset_actions.download(uow, ws, expiring["id"])
    assert gone.value.status_code == 404


@pytest.fixture
async def client(env, n8n):  # noqa: F811
    from api.deps import get_current_active_user, get_current_workspace_id, get_uow
    from main import create_app

    uow, (user_id, ws) = env
    app = create_app()

    class _User:
        id = user_id

    async def _uow():
        return uow

    app.dependency_overrides[get_uow] = _uow
    app.dependency_overrides[get_current_active_user] = lambda: _User()
    app.dependency_overrides[get_current_workspace_id] = lambda: ws
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        yield http, uow, (user_id, ws)


def _data(response: httpx.Response):
    body = response.json()
    assert response.status_code == 200, body
    return body["data"]


async def test_n8n_and_file_http(client) -> None:
    http, _, (user_id, ws) = client
    record = _data(
        await http.post(
            "/api/steward/pipelines/bootstrap", json={"name": "接口 n8n", "description": ""}
        )
    )["record"]
    pid = record["pipelineId"]
    status = _data(await http.get("/api/steward/status"))
    assert status["n8n"]["configured"] and status["n8n"]["api_url"] == "http://n8n.test/api/v1"
    dry = _data(await http.post(f"/api/pipelines/{pid}/dry-run?max_rows=100"))
    assert dry["engine"] == "n8n" and dry["rows_out"] == 2
    scope = asset_scripts.UploadScope(
        ws, pid, record["n8nWorkflowId"], "inv-http", "preview", user_id
    )
    token = asset_actions.issue_upload_token(scope)
    uploaded = await http.post(
        "/api/file-transfer/upload",
        headers={"Authorization": f"Bearer {token}"},
        files={"file": ("r.csv", io.BytesIO(b"x,y\n1,2\n"), "text/csv")},
        data={"idempotency_key": "one"},
    )
    ref = _data(uploaded)["file_ref"]
    assert ref["name"] == "r.csv" and ref["size"] == 8
    assert _data(await http.get(f"/api/file-assets/{ref['id']}"))["id"] == ref["id"]
    downloaded = await http.get(f"/api/file-assets/{ref['id']}/download")
    assert (
        downloaded.content == b"x,y\n1,2\n"
        and downloaded.headers["x-content-type-options"] == "nosniff"
    )
    share = _data(await http.post(f"/api/file-assets/{ref['id']}/share"))
    public = await http.get(share["share_url"])
    assert public.status_code == 200 and public.content == b"x,y\n1,2\n"
    assert _data(await http.delete(f"/api/file-assets/{ref['id']}/share"))["status"] == "revoked"
    assert (await http.get(share["share_url"])).status_code == 404
    unauthorized = await http.post(
        "/api/file-transfer/upload", files={"file": ("r.csv", io.BytesIO(b"x"), "text/csv")}
    )
    assert unauthorized.status_code == 401
