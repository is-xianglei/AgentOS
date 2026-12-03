"""人工数据集 D1 的 PostgreSQL 集成测试（docs/data-integration-design.html）。

对象存储与任务队列用进程内替身：导入消息由测试直接交给 handle_import_message，验证状态机与数据落库。
"""

import io
import json

import httpx
import pytest

from core import object_storage, task_queue
from core.errors import AgentException
from core.task_queue import TaskQueueUnavailable
from dataset import actions as dataset_actions
from dataset import imports as import_scripts
from dataset import service as dataset_scripts
from dataset import sharing as share_scripts
from dataset.schemas import (
    CreateShareRequest,
    CreateTableRequest,
    ReviewChangeRequest,
    RowEditsRequest,
)
from ontology import service as ontology_scripts
from ontology import workspace as workspace_scripts
from ontology.schemas import DraftCreateRequest, OntologyCreateRequest, WorkspaceSaveRequest
from tests.test_ontology_flow_pg import DEVICES, SITES, _structure, env  # noqa: F401

pytestmark = pytest.mark.anyio


class _Store:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    async def put(self, key: str, data: bytes, content_type: str = "") -> None:
        self.objects[key] = data

    async def get(self, key: str) -> bytes:
        return self.objects[key]

    async def remove(self, key: str) -> None:
        self.objects.pop(key, None)


@pytest.fixture
def infra(monkeypatch: pytest.MonkeyPatch):
    store = _Store()
    published: list[dict] = []

    async def publish(name: str, payload: dict, msg_id: str) -> None:
        assert name == "dataset.import" and msg_id.startswith("dataset.import:")
        published.append(dict(payload))

    monkeypatch.setattr(object_storage, "put_object", store.put)
    monkeypatch.setattr(object_storage, "get_object", store.get)
    monkeypatch.setattr(object_storage, "remove_object", store.remove)
    monkeypatch.setattr(task_queue, "publish", publish)
    return store, published


def _table(name: str, columns: list[dict], primary_key: str = "") -> CreateTableRequest:
    return CreateTableRequest.model_validate(
        {"name": name, "columns": columns, "primary_key": primary_key}
    )


async def _drain(uow, published: list[dict]) -> None:
    while published:
        await dataset_actions.handle_import_message(uow, published.pop(0))


async def test_import_flow(env, infra) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    store, published = infra
    data = "﻿设备编号,温度,备注\nD1,90,\nD2,,备用\n".encode()

    job = await dataset_actions.start_import(uow, ws, user_id, filename="台账.csv", data=data)
    assert job.status == "queued" and job.progress == 5 and job.filename == "台账.csv"
    assert published == [{"job_id": job.job_id, "kind": "inspect"}]
    assert list(store.objects) == [f"imports/{job.job_id}/source.csv"]

    await _drain(uow, published)
    ready = await uow.read(import_scripts.read_import_job, ws, user_id, job.job_id)
    assert ready.status == "ready" and ready.progress == 100 and ready.phase == "表格解析完成"
    assert ready.sheet_name == "CSV" and ready.rowcount == 2
    assert ready.columns == [
        {"name": "设备编号", "type": "string"},
        {"name": "温度", "type": "integer"},
        {"name": "备注", "type": "string"},
    ]
    assert ready.preview_rows[1] == {"设备编号": "D2", "温度": None, "备注": "备用"}

    # 温度声明为非空：后台校验失败，保留解析结果，改字段后可直接重提。
    columns = [
        {"name": "device_id", "source_key": "设备编号", "display_name": "", "type": "string"},
        {"name": "temperature", "source_key": "温度", "type": "integer", "nullable": False},
        {"name": "remark", "source_key": "备注", "type": "string"},
    ]
    await dataset_actions.commit_import(
        uow, ws, user_id, job.job_id, _table("台账", columns, "device_id")
    )
    await _drain(uow, published)
    failed = await uow.read(import_scripts.read_import_job, ws, user_id, job.job_id)
    assert failed.status == "failed" and failed.phase == "数据集创建失败"
    assert failed.error == "数据集「台账」上传数据第 2 行的非空列「temperature」不能为空"
    assert failed.columns and failed.preview_rows

    columns[1]["nullable"] = True
    await dataset_actions.commit_import(
        uow, ws, user_id, job.job_id, _table("台账", columns, "device_id")
    )
    await _drain(uow, published)
    done = await uow.read(import_scripts.read_import_job, ws, user_id, job.job_id)
    assert done.status == "completed" and done.phase == "数据集创建完成" and not store.objects
    assert done.result["source"] == "upload" and done.result["rowcount"] == 2
    assert done.result["columns"] == ["device_id", "temperature", "remark"]
    preview = await dataset_actions.preview_dataset(uow, ws, done.result["id"], 0, 10)
    assert preview.rows[0] == {"device_id": "D1", "temperature": 90, "remark": None}
    page = await uow.read(dataset_scripts.list_overview, ws, 1, 20, "manual", "台", "created_at")
    assert [item.name for item in page.items] == ["台账"]

    # 状态不对的提交与重复消息：409 / 直接确认。
    with pytest.raises(AgentException) as stale:
        await dataset_actions.commit_import(uow, ws, user_id, job.job_id, _table("台账2", columns))
    assert stale.value.message == "导入任务当前状态为 completed，不能提交"
    await dataset_actions.handle_import_message(uow, {"job_id": job.job_id, "kind": "commit"})

    with pytest.raises(AgentException) as other:
        await uow.read(import_scripts.read_import_job, ws, user_id + 1, job.job_id)
    assert other.value.status_code in {403, 404}


async def test_import_rejects_and_dispatch_failure(env, infra, monkeypatch) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    with pytest.raises(AgentException) as wrong:
        await dataset_actions.start_import(uow, ws, user_id, filename="a.json", data=b"[]")
    assert wrong.value.message == "在线新建表格仅支持 CSV、XLSX 或 XLS 文件"

    async def broken(name: str, payload: dict, msg_id: str) -> None:
        raise TaskQueueUnavailable("down")

    monkeypatch.setattr(task_queue, "publish", broken)
    with pytest.raises(AgentException) as down:
        await dataset_actions.start_import(uow, ws, user_id, filename="a.csv", data=b"a\n1\n")
    assert down.value.status_code == 503
    assert down.value.message == "后台任务通道不可用，数据集导入任务未投递"


async def test_manual_table_edit_contract_and_export(env, infra) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    created = await dataset_actions.create_table(
        uow,
        ws,
        user_id,
        _table(
            "设备空表",
            [
                {"name": "code", "source_key": "code", "display_name": "编号"},
                {"name": "qty", "source_key": "qty", "display_name": "数量", "type": "integer"},
            ],
        ),
    )
    assert created.version_no == 1 and created.rowcount == 0 and created.source == "manual"
    assert created.columns == ["code", "qty"] and created.primary_key == ""
    with pytest.raises(AgentException) as no_key:
        await dataset_actions.edit_rows(
            uow,
            ws,
            created.id,
            RowEditsRequest(
                base_version_no=1, updates=[{"key": {"code": "A"}, "values": {"qty": 1}}]
            ),
        )
    assert no_key.value.message.startswith("修改/删除行需要先声明主键契约")

    inserted = await dataset_actions.edit_rows(
        uow,
        ws,
        created.id,
        RowEditsRequest(
            base_version_no=1,
            inserts=[{"values": {"code": "A", "qty": 1}}, {"values": {"code": "B", "qty": "2"}}],
        ),
    )
    assert (inserted.version_no, inserted.rowcount, inserted.inserted) == (2, 2, 2)
    with pytest.raises(AgentException) as typed:
        await dataset_actions.edit_rows(
            uow,
            ws,
            created.id,
            RowEditsRequest(base_version_no=2, inserts=[{"values": {"code": "C", "qty": "多"}}]),
        )
    assert "不符合声明类型 integer（整数）" in typed.value.message

    contract = await dataset_actions.declare_primary_key(uow, ws, created.id, "code")
    assert (contract.primary_key, contract.rows_validated) == ("code", 2)
    edited = await dataset_actions.edit_rows(
        uow,
        ws,
        created.id,
        RowEditsRequest(
            base_version_no=2,
            updates=[{"key": {"code": "A"}, "values": {"qty": 5}}],
            deletes=[{"key": {"code": "B"}}],
        ),
    )
    assert (edited.version_no, edited.rowcount, edited.updated, edited.deleted) == (3, 1, 1, 1)
    with pytest.raises(AgentException) as conflict:
        await dataset_actions.edit_rows(
            uow,
            ws,
            created.id,
            RowEditsRequest(base_version_no=2, inserts=[{"values": {"code": "Z"}}]),
        )
    assert conflict.value.status_code == 409
    assert conflict.value.message == "数据已更新到 v3（你正在编辑的是 v2），请刷新后重新修改"
    assert conflict.value.details == {"current_version_no": 3}

    content, filename, media = await dataset_actions.export_dataset(uow, ws, created.id, "csv")
    assert filename == "设备空表.csv" and media.startswith("text/csv")
    assert content == b"\xef\xbb\xbfcode,qty\r\nA,5\r\n"
    xlsx, xlsx_name, _ = await dataset_actions.export_dataset(uow, ws, created.id, "xlsx")
    assert xlsx_name == "设备空表.xlsx" and xlsx[:2] == b"PK"

    # 上传新版本：表头可以是字段标识；结构不一致按原文报错。
    upload = await dataset_actions.upload_manual_version(
        uow, ws, created.id, filename="v.csv", data=b"code,qty\nA,6\nC,7\n"
    )
    assert (upload.version_no, upload.rowcount, upload.columns_added) == (4, 2, [])
    with pytest.raises(AgentException) as header:
        await dataset_actions.upload_manual_version(
            uow, ws, created.id, filename="v.csv", data=b"qty,code\n1,A\n"
        )
    assert header.value.message.startswith("上传的新版本列结构与字段契约不一致")
    with pytest.raises(AgentException) as pdf:
        await dataset_actions.upload_manual_version(
            uow, ws, created.id, filename="v.pdf", data=b"%PDF"
        )
    assert pdf.value.message == "已定义字段契约的数据集只支持上传 CSV、XLSX、XLS 或 JSON 数据文件"
    # 失败路径都释放了写锁：还能继续出版本。
    again = await dataset_actions.upload_manual_version(
        uow, ws, created.id, filename="v.csv", data=b"code,qty\nA,6\n"
    )
    assert again.version_no == 5


async def _bound_ontology(uow, ws: int, user_id: int, sites_id: int, devices_id: int) -> None:
    created = await uow.write(
        ontology_scripts.create_ontology,
        ws,
        user_id,
        OntologyCreateRequest(name="绑定检查", domain="制造"),
    )
    draft = await uow.write(
        ontology_scripts.create_draft,
        ws,
        created.id,
        created.current_release_id,
        user_id,
        DraftCreateRequest(),
    )
    workspace = await uow.read(workspace_scripts.read_version_workspace, ws, created.id, draft.id)
    structure = _structure(sites_id, devices_id)
    payload = WorkspaceSaveRequest(
        base_revision=workspace.revision, **{k: v for k, v in structure.items() if k != "ids"}
    )
    await uow.write(workspace_scripts.save_version_workspace, ws, created.id, draft.id, payload)


async def test_bindings_lock_primary_key_and_block_delete(env, infra) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    sites = await dataset_actions.upload_dataset(
        uow,
        ws,
        user_id,
        filename="sites.csv",
        data=SITES,
        name="sites",
        kind="raw",
        primary_key="site_id",
        write_mode="upsert",
    )
    devices = await dataset_actions.upload_dataset(
        uow,
        ws,
        user_id,
        filename="devices.csv",
        data=DEVICES,
        name="devices",
        kind="raw",
        primary_key="device_id",
        write_mode="upsert",
    )
    await _bound_ontology(uow, ws, user_id, sites.id, devices.id)

    with pytest.raises(AgentException) as locked:
        await dataset_actions.declare_primary_key(uow, ws, devices.id, "name")
    assert locked.value.message.startswith("该数据集已被 ")
    assert "主键已锁定" in locked.value.message
    # 主键不变时可以重复声明。
    same = await dataset_actions.declare_primary_key(uow, ws, devices.id, "device_id")
    assert same.rows_validated == 3

    with pytest.raises(AgentException) as rekey:
        await dataset_actions.edit_rows(
            uow,
            ws,
            devices.id,
            RowEditsRequest(
                base_version_no=1,
                updates=[{"key": {"device_id": "D1"}, "values": {"device_id": "D9"}}],
            ),
        )
    assert (
        rekey.value.code == "mapped_primary_key_rekey_forbidden" and rekey.value.status_code == 409
    )

    with pytest.raises(AgentException) as in_use:
        await uow.write(dataset_scripts.delete_dataset, ws, user_id, devices.id)
    assert in_use.value.status_code == 409
    assert in_use.value.message.startswith("数据集被 0 条流水线、")
    kinds = {item["kind"] for item in in_use.value.details["mappings"]}
    assert kinds == {"object", "link"} and in_use.value.details["consumers"] == []

    spare = await dataset_actions.create_table(
        uow, ws, user_id, _table("可删除", [{"name": "a", "source_key": "a"}])
    )
    deleted = await uow.write(dataset_scripts.delete_dataset, ws, user_id, spare.id)
    assert deleted.status == "deleted"
    with pytest.raises(AgentException) as gone:
        await dataset_actions.preview_dataset(uow, ws, spare.id, 0, 10)
    assert gone.value.status_code == 404


async def test_share_public_edit_and_review(env, infra) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    table = await dataset_actions.create_table(
        uow,
        ws,
        user_id,
        _table(
            "外部维护",
            [
                {"name": "code", "source_key": "code"},
                {"name": "qty", "source_key": "qty", "type": "integer"},
            ],
            "code",
        ),
    )
    await dataset_actions.edit_rows(
        uow,
        ws,
        table.id,
        RowEditsRequest(base_version_no=1, inserts=[{"values": {"code": "A", "qty": 1}}]),
    )
    with pytest.raises(AgentException) as bad_days:
        await dataset_actions.create_share(
            uow, ws, user_id, table.id, CreateShareRequest(permission="edit", expires_in_days=400)
        )
    assert bad_days.value.message == "有效期须为 1 至 365 天，或留空表示长期有效"
    view = await dataset_actions.create_share(uow, ws, user_id, table.id, CreateShareRequest())
    edit = await dataset_actions.create_share(
        uow,
        ws,
        user_id,
        table.id,
        CreateShareRequest(permission="edit", label="供应商", expires_in_days=None),
    )
    assert view.permission == "view" and view.expires_at is not None and edit.expires_at is None
    listed = await dataset_actions.list_shares(uow, ws, user_id, table.id)
    assert [item.token for item in listed] == [edit.token, view.token]

    page = await dataset_actions.public_view(uow, view.token, 0, 50)
    assert page.dataset.version_no == 2 and page.dataset.rows == [{"code": "A", "qty": "1"}]
    assert page.dataset.column_meta["code"]["nullable"] is False and page.changes == []
    with pytest.raises(AgentException) as readonly:
        await dataset_actions.public_submit(
            uow, view.token, RowEditsRequest(base_version_no=2, inserts=[{"values": {"code": "B"}}])
        )
    assert readonly.value.message == "该分享链接仅支持查看，不能提交修改"

    change = await dataset_actions.public_submit(
        uow,
        edit.token,
        RowEditsRequest(base_version_no=2, inserts=[{"values": {"code": "B", "qty": 2}}]),
    )
    assert change.status == "pending" and change.summary == {
        "updated": 0,
        "inserted": 1,
        "deleted": 0,
        "result_rows": 2,
    }
    with pytest.raises(AgentException) as pending:
        await dataset_actions.public_submit(
            uow,
            edit.token,
            RowEditsRequest(base_version_no=2, inserts=[{"values": {"code": "C", "qty": 3}}]),
        )
    assert pending.value.message == "已有一份修改正在审批，请等待审批完成后再提交"
    edit_page = await dataset_actions.public_view(uow, edit.token, 0, 50)
    assert [item.id for item in edit_page.changes] == [change.id]

    tasks = await uow.read(share_scripts.list_share_changes, ws, None, "pending", "供应", 1, 10)
    assert tasks.total == 1 and tasks.items[0].share_label == "供应商" and tasks.items[0].edits
    with pytest.raises(AgentException) as no_reason:
        await dataset_actions.review_change(
            uow, ws, user_id, change.id, ReviewChangeRequest(decision="reject")
        )
    assert no_reason.value.message == "驳回时必须填写具体原因"
    approved = await dataset_actions.review_change(
        uow, ws, user_id, change.id, ReviewChangeRequest(decision="APPROVE", comment="好")
    )
    assert approved.status == "approved" and approved.applied_version_no == 3
    with pytest.raises(AgentException) as twice:
        await dataset_actions.review_change(
            uow, ws, user_id, change.id, ReviewChangeRequest(decision="approve")
        )
    assert twice.value.message == "该任务已是 approved 状态，不能重复审批"

    # 基线落后：批准时拒绝，提示驳回重提。
    stale = await dataset_actions.public_submit(
        uow, edit.token, RowEditsRequest(base_version_no=3, deletes=[{"key": {"code": "A"}}])
    )
    await dataset_actions.edit_rows(
        uow,
        ws,
        table.id,
        RowEditsRequest(base_version_no=3, inserts=[{"values": {"code": "D", "qty": 4}}]),
    )
    with pytest.raises(AgentException) as behind:
        await dataset_actions.review_change(
            uow, ws, user_id, stale.id, ReviewChangeRequest(decision="approve")
        )
    assert behind.value.message.startswith("该数据集已更新到 v4，外部修改基于 v3。")
    rejected = await dataset_actions.review_change(
        uow, ws, user_id, stale.id, ReviewChangeRequest(decision="reject", comment="请刷新后重提")
    )
    assert rejected.status == "rejected" and rejected.review_comment == "请刷新后重提"

    revoked = await uow.write(share_scripts.revoke_share, ws, user_id, view.id)
    assert revoked.status == "revoked"
    with pytest.raises(AgentException) as dead:
        await dataset_actions.public_view(uow, view.token, 0, 50)
    assert dead.value.status_code == 404 and dead.value.message == "分享链接不存在或已失效"


@pytest.fixture
async def client(env, infra):  # noqa: F811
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


async def test_manual_dataset_http(client: httpx.AsyncClient) -> None:
    created = _data(
        await client.post(
            "/api/datasets/create-table",
            json={
                "name": "接口表",
                "columns": [{"name": "code"}, {"name": "qty", "type": "integer"}],
                "primary_key": "code",
            },
        )
    )
    dataset_id = created["id"]
    edited = _data(
        await client.post(
            f"/api/datasets/{dataset_id}/rows/edit",
            json={"base_version_no": 1, "inserts": [{"values": {"code": "A", "qty": 1}}]},
        )
    )
    assert edited["version_no"] == 2
    upload = _data(
        await client.post(
            f"/api/datasets/{dataset_id}/upload",
            files={"file": ("v.csv", io.BytesIO(b"code,qty\nA,2\n"), "text/csv")},
        )
    )
    assert upload["version_no"] == 3 and upload["dataset_name"] == "接口表"
    listed = _data(await client.get("/api/datasets?source=manual&search=接口&sort_by=created_at"))
    assert [item["name"] for item in listed["items"]] == ["接口表"]
    preview = _data(await client.get(f"/api/datasets/{dataset_id}/preview?limit=1000&offset=0"))
    assert preview["limit"] == 1000 and preview["rows"] == [{"code": "A", "qty": 2}]

    exported = await client.get(f"/api/datasets/{dataset_id}/export?format=csv")
    assert exported.status_code == 200
    assert (
        "filename*=UTF-8''%E6%8E%A5%E5%8F%A3%E8%A1%A8.csv"
        in exported.headers["content-disposition"]
    )

    share = _data(
        await client.post(
            f"/api/manual-dataset-sharing/{dataset_id}/shares",
            json={"permission": "edit", "label": "接口", "expires_in_days": 7},
        )
    )
    shares = _data(await client.get(f"/api/manual-dataset-sharing/{dataset_id}/shares"))
    assert shares[0]["token"] == share["token"]
    public = _data(await client.get(f"/api/public/manual-datasets/{share['token']}?limit=10"))
    assert public["share"]["permission"] == "edit" and public["dataset"]["total_rows"] == 1
    submitted = _data(
        await client.post(
            f"/api/public/manual-datasets/{share['token']}/changes",
            json={"base_version_no": 3, "updates": [{"key": {"code": "A"}, "values": {"qty": 9}}]},
        )
    )
    changes = _data(
        await client.get("/api/manual-dataset-sharing/changes?status=pending&page=1&page_size=1")
    )
    assert changes["total"] == 1 and changes["items"][0]["id"] == submitted["id"]
    reviewed = _data(
        await client.post(
            f"/api/manual-dataset-sharing/changes/{submitted['id']}/review",
            json={"decision": "approve", "comment": ""},
        )
    )
    assert reviewed["applied_version_no"] == 4
    bad = await client.get(f"/api/public/manual-datasets/{'x' * 20}")
    assert (
        bad.status_code == 404
        and json.loads(bad.text)["error"]["message"] == "分享链接不存在或已失效"
    )
    deleted = _data(await client.delete(f"/api/manual-dataset-sharing/shares/{share['id']}"))
    assert deleted["status"] == "revoked"
    removed = _data(await client.delete(f"/api/datasets/{dataset_id}"))
    assert removed == {"status": "deleted", "id": dataset_id}
