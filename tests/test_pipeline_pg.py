"""数据流水线 D3a 的测试（docs/data-integration-design.html「D3 数据流水线」）。

契约纯逻辑直接测；数据库流程用真实 PostgreSQL，沙箱执行器与对象存储用替身，覆盖新建、脚本保存复验、试运行、
全量校验、发布凭证复核、启停、克隆、归档与权限。
"""

import json

import httpx
import pytest

from core import object_storage
from core.errors import AgentException
from dataset.pipeline import actions as pipeline_actions
from dataset.pipeline import contract
from dataset.pipeline import service as pipeline_scripts
from dataset.pipeline.actions import PipelineEngineError, ScriptRun
from dataset.pipeline.schemas import PipelineCreate, PipelineUpdate
from tests.test_dataset_curated_pg import _add_member
from tests.test_ontology_flow_pg import env  # noqa: F401

pytestmark = pytest.mark.anyio

ROWS = [{"id": 1, "name": "A", "amount": 100.5}, {"id": 2, "name": "B", "amount": 200.0}]


def _defs(**overrides) -> list[dict]:
    base = [
        {
            "source_key": "id",
            "field_key": "id",
            "field_name": "编号",
            "field_type": "integer",
            "is_primary_key": True,
            "nullable": True,
        },
        {
            "source_key": "name",
            "field_key": "title",
            "field_name": "名称",
            "field_type": "string",
            "is_primary_key": False,
            "nullable": False,
        },
        {
            "source_key": "amount",
            "field_key": "amount",
            "field_name": "金额",
            "field_type": "float",
            "is_primary_key": False,
            "nullable": True,
        },
    ]
    for key, value in overrides.items():
        base[0][key] = value
    return base


# ------------------------------------------------------------------ 纯逻辑


def test_contract_structure_and_normalize() -> None:
    normalized = contract.normalize_definitions(
        [{"source_key": "a", "field_type": "int", "is_primary_key": True}, {"field_key": ""}, "x"]
    )
    assert normalized == [
        {
            "source_key": "a",
            "field_key": "a",
            "field_name": "a",
            "field_type": "integer",
            "is_primary_key": True,
            "nullable": False,
        }
    ]
    errors = contract.validate_contract_structure(
        [
            {"source_key": "a", "field_key": "1a", "field_name": "x", "field_type": "uuid"},
            {"source_key": "a", "field_key": "b", "field_name": "", "field_type": "string"},
            {"source_key": "c", "field_key": "b", "field_name": "c", "field_type": ""},
        ]
    )
    assert errors == [
        "字段「1a」的数据类型「uuid」不受支持；可选：string, integer, float, boolean, timestamp, json",
        "字段标识「1a」不合法：须以字母或下划线开头，仅含字母/数字/下划线（入湖列名约束）",
        "第 2 个字段的字段名称不能为空",
        "原始列「a」重复定义：同一输出列不能映射为多个入湖字段",
        "第 3 个字段的字段类型不能为空",
        "字段标识「b」重复：多个列映射到了同一个入湖列名",
    ]


def test_value_type_ok() -> None:
    assert contract.value_type_ok(None, "integer") and contract.value_type_ok("1,000", "integer")
    assert not contract.value_type_ok(True, "integer") and not contract.value_type_ok(
        "1.5", "integer"
    )
    assert contract.value_type_ok(1.5, "float") and contract.value_type_ok({"a": 1}, "json")
    assert contract.value_type_ok("[1]", "json") and not contract.value_type_ok(5, "json")
    assert contract.value_type_ok("yes", "boolean") and not contract.value_type_ok("是", "boolean")
    assert contract.value_type_ok("2026-12-02 08:00", "timestamp")
    assert contract.value_type_ok([1], "string") and not contract.value_type_ok([1], "integer")


def test_full_validation_messages() -> None:
    rows = [{"id": 1, "name": "A"}, {"id": 1, "name": None}, {"id": "x", "name": "C"}]
    issues = contract.full_validation(_defs(), rows, truncated=True)
    messages = [item["message"] for item in issues]
    assert messages[0] == "试运行输出超过暂存上限，本次仅有 3 行，无法完成全量发布校验"
    assert "原始列「amount」在流水线输出中不存在" in messages
    assert "字段类型声明为「integer」，但第 [3] 行无法按该类型解析" in messages
    assert "主键组合「id」第 1 行与第 2 行重复（全量校验，共 3 行）" in messages
    assert "列「title」不允许为空，但全量数据中存在 1 个空值" in messages


def test_apply_contract_and_normalize_rows() -> None:
    applied = contract.apply_contract("产物", _defs(), ROWS)
    assert applied[0] == {"id": 1, "title": "A", "amount": 100.5}
    with pytest.raises(contract.PipelineContractError, match="未声明字段 \\['extra'\\]"):
        contract.apply_contract("产物", _defs(), [{**ROWS[0], "extra": 1}])
    with pytest.raises(contract.PipelineContractError, match="非空列「title」为空"):
        contract.apply_contract("产物", _defs(), [{"id": 1, "name": "", "amount": 1}])
    assert contract.normalize_rows({"a": 1}, 10) == [{"a": 1}]
    assert contract.normalize_rows([1, {"b": 2}], 10) == [{"value": 1}, {"b": 2}]
    assert contract.normalize_rows("x", 10) == [{"value": "x"}]
    with pytest.raises(contract.PipelineContractError, match="上限 2 行，实际 3 行"):
        contract.normalize_rows([{}, {}, {}], 2)


# ------------------------------------------------------------------ 数据库流程


class _Store:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    async def put(self, key: str, data: bytes, content_type: str = "") -> None:
        self.objects[key] = data

    async def get(self, key: str) -> bytes:
        if key not in self.objects:
            raise object_storage.ObjectStorageUnavailable("missing")
        return self.objects[key]

    async def remove_prefix(self, prefix: str) -> None:
        for key in [key for key in self.objects if key.startswith(prefix)]:
            del self.objects[key]


@pytest.fixture
def engine(monkeypatch: pytest.MonkeyPatch):
    store = _Store()
    state = {"rows": list(ROWS), "error": None, "engine_error": None, "scripts": []}

    async def run_python(script: str, *, timeout: int, params=None, cancel=None) -> ScriptRun:
        state["scripts"].append(script)
        if state["engine_error"]:
            raise PipelineEngineError(state["engine_error"])
        return ScriptRun(
            rows=[dict(row) for row in state["rows"]],
            stdout="hello\n",
            error=state["error"],
            traceback='Traceback\n  File "<string>", line 2\n' if state["error"] else "",
            duration_ms=12,
        )

    monkeypatch.setattr(pipeline_actions, "run_python", run_python)
    monkeypatch.setattr(object_storage, "put_object", store.put)
    monkeypatch.setattr(object_storage, "get_object", store.get)
    monkeypatch.setattr(object_storage, "remove_prefix", store.remove_prefix)
    return state, store


async def _python_pipeline(uow, ws: int, user_id: int, name: str = "订单取数"):
    return await uow.write(
        pipeline_scripts.create_pipeline,
        ws,
        user_id,
        PipelineCreate(
            name=name,
            description="d",
            definition={"engine": "python", "nodes": [], "edges": [], "python": {}},
        ),
    )


async def test_python_pipeline_flow(env, engine) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    state, store = engine
    created = await _python_pipeline(uow, ws, user_id)
    assert created.status == "draft" and not created.enabled and created.engine == "python"
    with pytest.raises(AgentException) as dup:
        await _python_pipeline(uow, ws, user_id)
    assert dup.value.message == "已存在同名 Pipeline，请更换名称。"
    with pytest.raises(AgentException) as canvas:
        await uow.write(
            pipeline_scripts.create_pipeline,
            ws,
            user_id,
            PipelineCreate(name="x", definition={"engine": "canvas"}),
        )
    assert canvas.value.message.startswith("仅支持创建 n8n 流水线或 Python 脚本流水线")

    # 没保存脚本不能试运行；执行与保存（复验）。
    with pytest.raises(AgentException) as unsaved:
        await pipeline_actions.dry_run(uow, ws, user_id, created.id, 100)
    assert unsaved.value.message == "该 Python 脚本流水线尚未保存脚本，无法试运行。"
    executed = await pipeline_actions.execute_script(uow, ws, user_id, created.id, "result = []")
    assert executed.ok and executed.row_count == 2 and executed.columns == ["id", "name", "amount"]
    assert executed.timeout_seconds == 120
    state["error"] = "脚本执行失败（ValueError）：坏了"
    failed = await pipeline_actions.execute_script(uow, ws, user_id, created.id, "boom")
    assert not failed.ok and failed.row_count == 0 and "<string>" in failed.traceback
    with pytest.raises(AgentException) as rejected:
        await pipeline_actions.save_script(uow, ws, user_id, created.id, "boom")
    assert (
        rejected.value.message == "保存前校验执行失败，脚本未保存：脚本执行失败（ValueError）：坏了"
    )
    state["error"] = None
    state["engine_error"] = "本次执行已被用户取消。"
    with pytest.raises(AgentException) as cancelled:
        await pipeline_actions.execute_script(uow, ws, user_id, created.id, "x")
    assert cancelled.value.status_code == 502
    state["engine_error"] = None
    for script in ("result = [1]", "result = [2]"):
        saved = await pipeline_actions.save_script(uow, ws, user_id, created.id, script)
    assert saved.pipeline.definition["python"]["script"] == "result = [2]"
    assert saved.pipeline.definition["python"]["output_columns"] == ["id", "name", "amount"]
    versions = await uow.read(pipeline_scripts.list_script_versions, ws, created.id)
    assert [item.version_no for item in versions.items] == [2, 1]

    # 试运行：结果暂存，每条流水线只留最近一次；分页读取按契约改名。
    first = await pipeline_actions.dry_run(uow, ws, user_id, created.id, 100)
    assert first.rows_out == 2 and first.outputs[0].dataset_name == "订单取数 curated"
    assert not first.outputs[0].dataset_exists and first.outputs[0].gate_error is None
    second = await pipeline_actions.dry_run(uow, ws, user_id, created.id, 1)
    assert list(store.objects) == [f"dry-runs/{created.id}/{second.dry_run_id}.json"]
    assert len(second.outputs[0].sample) == 1
    page = await pipeline_actions.dry_run_rows(uow, ws, created.id, second.dry_run_id, 0, 1, 1)
    assert page.total == 2 and page.rows == [ROWS[0]]

    # 没校验不能发布；校验失败不写凭证；校验通过写凭证。
    with pytest.raises(AgentException) as unattested:
        await pipeline_actions.publish(uow, ws, user_id, created.id, False)
    assert unattested.value.message.startswith("发布前必须完成最近一次执行预览与字段定义的全量校验")
    bad = await pipeline_actions.validate_definitions(
        uow, ws, user_id, created.id, second.dry_run_id, _defs(field_type="boolean")
    )
    assert not bad.valid and any("boolean" in item.message for item in bad.errors)
    with pytest.raises(AgentException) as stale_id:
        await pipeline_actions.validate_definitions(
            uow, ws, user_id, created.id, first.dry_run_id, _defs()
        )
    assert stale_id.value.status_code == 404
    good = await pipeline_actions.validate_definitions(
        uow, ws, user_id, created.id, second.dry_run_id, _defs()
    )
    assert good.valid and good.errors == []

    # 字段契约改了 → 凭证失效；改回同样内容后重新校验再发布。
    await uow.write(
        pipeline_scripts.update_pipeline,
        ws,
        user_id,
        created.id,
        PipelineUpdate(column_definitions=_defs(field_name="ID")),
    )
    with pytest.raises(AgentException) as changed:
        await pipeline_actions.publish(uow, ws, user_id, created.id, False)
    assert changed.value.message.startswith("发布前必须完成")
    await pipeline_actions.validate_definitions(
        uow, ws, user_id, created.id, second.dry_run_id, _defs(field_name="ID")
    )
    # 暂存结果被篡改：拒绝发布并作废凭证。
    key = f"dry-runs/{created.id}/{second.dry_run_id}.json"
    tampered = json.loads(store.objects[key])
    tampered["outputs"][0]["rows"][0]["name"] = "Z"
    store.objects[key] = json.dumps(tampered).encode()
    with pytest.raises(AgentException) as altered:
        await pipeline_actions.publish(uow, ws, user_id, created.id, False)
    assert altered.value.message.startswith("最近一次试运行校验凭证与暂存输出不一致")
    third = await pipeline_actions.dry_run(uow, ws, user_id, created.id, 100)
    await pipeline_actions.validate_definitions(
        uow, ws, user_id, created.id, third.dry_run_id, _defs(field_name="ID")
    )
    published = await pipeline_actions.publish(uow, ws, user_id, created.id, False)
    assert (published.status, published.version, published.enabled, published.warnings) == (
        "published",
        1,
        False,
        None,
    )

    # 发布后：只能改名称与描述，脚本封版；可以启用、停用。
    with pytest.raises(AgentException) as sealed:
        await uow.write(
            pipeline_scripts.update_pipeline,
            ws,
            user_id,
            created.id,
            PipelineUpdate(column_definitions=[]),
        )
    assert sealed.value.message.endswith("不可修改字段：column_definitions。")
    renamed = await uow.write(
        pipeline_scripts.update_pipeline,
        ws,
        user_id,
        created.id,
        PipelineUpdate(name="订单取数 v1"),
    )
    assert renamed.name == "订单取数 v1"
    with pytest.raises(AgentException) as frozen:
        await pipeline_actions.save_script(uow, ws, user_id, created.id, "result=[]")
    assert frozen.value.message == "流水线已发布，脚本已封版不可修改。如需变更，请新建流水线。"
    enabled = await uow.write(pipeline_scripts.set_pipeline_enabled, ws, user_id, created.id, True)
    assert enabled.enabled
    with pytest.raises(AgentException) as again:
        await pipeline_actions.publish(uow, ws, user_id, created.id, False)
    assert again.value.message == "流水线已是已发布状态。"

    page_view = await uow.read(pipeline_scripts.list_pipelines, ws, "", "", "", None, 1, 10, True)
    assert (
        page_view.total == 1
        and page_view.overview.published == 1
        and page_view.overview.enabled == 1
    )
    assert (
        len(page_view.overview.trend_7d) == 7
        and page_view.items[0].column_definitions[1]["field_key"] == "title"
    )
    assert await uow.read(pipeline_scripts.list_pipeline_runs, ws, created.id, 50) == []

    # 克隆与归档。
    clone = await uow.write(pipeline_scripts.clone_pipeline, ws, user_id, created.id)
    assert clone.name == "订单取数 v1_复制" and clone.status == "draft" and not clone.enabled
    assert clone.definition["python"]["script"] == "result = [2]"
    clone2 = await uow.write(pipeline_scripts.clone_pipeline, ws, user_id, created.id)
    assert clone2.name == "订单取数 v1_复制2"
    archived = await uow.write(pipeline_scripts.archive_pipeline, ws, user_id, clone2.id)
    assert archived.status == "archived"
    listed = await uow.read(pipeline_scripts.list_pipelines, ws, "复制", "", "", None, 1, 10, False)
    assert [item.id for item in listed] == [clone.id]


async def test_permissions_and_enabled_rules(env, engine) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    member = await uow.write(_add_member, ws)
    created = await _python_pipeline(uow, ws, user_id)
    with pytest.raises(AgentException) as draft_enable:
        await uow.write(pipeline_scripts.set_pipeline_enabled, ws, user_id, created.id, True)
    assert draft_enable.value.message == "只有已发布的流水线才能启用。请先在编辑向导中完成发布。"
    with pytest.raises(AgentException) as foreign:
        await uow.write(
            pipeline_scripts.update_pipeline, ws, member, created.id, PipelineUpdate(name="改")
        )
    assert foreign.value.status_code == 403
    with pytest.raises(AgentException) as foreign_run:
        await pipeline_actions.execute_script(uow, ws, member, created.id, "x")
    assert foreign_run.value.status_code == 403
    with pytest.raises(AgentException) as definition:
        await uow.write(
            pipeline_scripts.update_pipeline,
            ws,
            user_id,
            created.id,
            PipelineUpdate(definition={"engine": "python"}),
        )
    assert definition.value.message.startswith("该流水线是 Python 脚本流水线")
    with pytest.raises(AgentException) as structure:
        await uow.write(
            pipeline_scripts.update_pipeline,
            ws,
            user_id,
            created.id,
            PipelineUpdate(
                column_definitions=[
                    {
                        "source_key": "a",
                        "field_key": "1a",
                        "field_name": "a",
                        "field_type": "string",
                    }
                ]
            ),
        )
    assert structure.value.message.startswith("字段契约结构非法：字段标识「1a」不合法")
    mine = await _python_pipeline(uow, ws, member, "成员的流水线")
    updated = await uow.write(
        pipeline_scripts.update_pipeline, ws, member, mine.id, PipelineUpdate(description="我的")
    )
    assert updated.description == "我的"
    status = await pipeline_actions.steward_status(uow, ws)
    assert status.pipelineCounts == {"draft": 2} and status.python.configured


@pytest.fixture
async def client(env, engine):  # noqa: F811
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
        yield http


def _data(response: httpx.Response):
    body = response.json()
    assert response.status_code == 200, body
    return body["data"]


async def test_pipeline_http(client: httpx.AsyncClient) -> None:
    created = _data(
        await client.post(
            "/api/pipelines",
            json={
                "name": "接口流水线",
                "description": "",
                "definition": {"engine": "python", "python": {}},
            },
        )
    )
    pid = created["id"]
    assert _data(await client.get("/api/pipelines"))[0]["id"] == pid
    page = _data(
        await client.get("/api/pipelines?paginated=true&page=1&page_size=10&engine=python")
    )
    assert page["total"] == 1 and page["overview"]["total"] == 1
    executed = _data(
        await client.post(f"/api/pipelines/{pid}/script/execute", json={"script": "result=[]"})
    )
    assert executed["ok"] and executed["row_count"] == 2
    assert _data(await client.post(f"/api/pipelines/{pid}/script/cancel")) == {"cancelled": False}
    saved = _data(await client.put(f"/api/pipelines/{pid}/script", json={"script": "result=[]"}))
    assert saved["execution"]["format_valid"]
    versions = _data(await client.get(f"/api/pipelines/{pid}/script/versions"))
    assert versions["items"][0]["version_no"] == 1
    dry = _data(await client.post(f"/api/pipelines/{pid}/dry-run?max_rows=100"))
    rows = _data(
        await client.get(
            f"/api/pipelines/{pid}/dry-run/{dry['dry_run_id']}/rows?page=1&page_size=50"
        )
    )
    assert rows["total"] == 2
    validated = _data(
        await client.post(
            f"/api/pipelines/{pid}/validate-definitions?dry_run_id={dry['dry_run_id']}",
            json={"column_definitions": _defs()},
        )
    )
    assert validated == {"valid": True, "errors": []}
    _data(await client.put(f"/api/pipelines/{pid}", json={"column_definitions": _defs()}))
    published = _data(await client.post(f"/api/pipelines/{pid}/publish", json={"enable": False}))
    assert published["status"] == "published"
    assert _data(await client.patch(f"/api/pipelines/{pid}/enabled", json={"enabled": True}))[
        "enabled"
    ]
    assert _data(await client.get(f"/api/pipelines/{pid}/runs")) == []
    missing = await client.get("/api/pipelines/runs/999999")
    assert missing.status_code == 404
    status = _data(await client.get("/api/steward/status"))
    assert status["n8n"]["configured"] is False and status["pipelineCounts"] == {"published": 1}
    clone = _data(await client.post(f"/api/pipelines/{pid}/clone"))
    assert _data(await client.delete(f"/api/pipelines/{clone['id']}")) == {
        "status": "archived",
        "id": clone["id"],
    }
    bad_id = await client.get(f"/api/pipelines/{pid}/dry-run/not-a-uuid/rows")
    assert bad_id.status_code == 422
