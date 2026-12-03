"""成品数据集 D2 的 PostgreSQL 集成测试（docs/data-integration-design.html「D2 成品数据集」）。

成品数据集用开发期的上传接口造数据（D4 的流水线入湖上线后改用任务池）；任务队列用进程内替身。
"""

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from core import task_queue
from core.errors import AgentException
from core.task_queue import TaskQueueUnavailable
from dataset import actions as dataset_actions
from dataset import curated as curated_scripts
from dataset import migrations as migration_scripts
from dataset import service as dataset_scripts
from dataset.actions import parse_upload
from dataset.models import DatasetRecord, DatasetVersionRecord, PipelineRecord
from dataset.rows import infer_columns
from dataset.schemas import ReviewEditItem
from dataset.service import DatasetService
from dataset.tasks import ingest
from tests.test_dataset_manual_pg import _bound_ontology
from tests.test_ontology_flow_pg import DEVICES, SITES, env  # noqa: F401
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord

pytestmark = pytest.mark.anyio

V2 = b"site_id,name,region\nS1,North Plant,east\nS3,West Plant,west\n"
V3 = b"site_id,name,region\nS1,North Plant,east\nS3,West Plant,west\nS4,New,north\n"
V4 = b"site_id,name,region\nS1,North Plant,south\nS4,New,north\n"


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict]]:
    sent: list[tuple[str, dict]] = []

    async def publish(name: str, payload: dict, msg_id: str) -> None:
        sent.append((name, dict(payload)))

    monkeypatch.setattr(task_queue, "publish", publish)
    return sent


def _ingest(
    db: Session, ws: int, user_id: int | None, name: str, data: bytes, key: str
) -> ingest.IngestOutcome:
    """成品数据集只由数据任务入湖产生：按 CSV 建一条已发布流水线（契约取推断的列类型），全量覆盖入湖。"""
    names, rows = parse_upload("data.csv", data)
    columns = infer_columns(names, rows, [key])
    definitions = tuple(
        {
            "source_key": item["name"],
            "field_key": item["name"],
            "field_name": item["name"],
            "field_type": item["type"],
            "is_primary_key": item["name"] == key,
            "nullable": bool(item["nullable"]) and item["name"] != key,
        }
        for item in columns
    )
    pipeline_name = f"{name}-pipeline"
    pipeline = db.scalars(
        select(PipelineRecord).where(
            PipelineRecord.workspace_id == ws, PipelineRecord.name == pipeline_name
        )
    ).first()
    if pipeline is None:
        pipeline = PipelineRecord(
            workspace_id=ws,
            name=pipeline_name,
            engine="python",
            status="published",
            enabled=True,
            definition={"engine": "python", "python": {}},
            column_definitions=list(definitions),
            created_by_user_id=user_id,
        )
        db.add(pipeline)
        db.flush()
    outcome = ingest.LakeIngest(db).ingest(
        pipeline,
        ingest.IngestRequest(
            workspace_id=ws,
            write_mode="overwrite",
            skip_empty=False,
            soft_delete_column="",
            cursor_column="",
            definitions=definitions,
            engine_columns=(),
            rows=tuple(dict(row) for row in rows),
            actor_user_id=user_id,
        ),
    )
    dataset = db.get(DatasetRecord, outcome.curated_dataset_id)
    if dataset is not None and dataset.name != name:
        dataset.name = name
        db.flush()
    return outcome


@dataclass(frozen=True)
class _Seeded:
    id: int
    version_no: int
    review_status: str


async def _curated(
    uow, ws: int, user_id: int, name: str = "sites_c", data: bytes = SITES, key: str = "site_id"
) -> _Seeded:
    outcome = await uow.write(_ingest, ws, user_id, name, data, key)
    return _Seeded(id=outcome.curated_dataset_id, version_no=1, review_status="pending_review")


async def _version(uow, curated_id: int, data: bytes, ws: int) -> _Seeded:
    def seed(db: Session) -> _Seeded:
        dataset = db.get(DatasetRecord, curated_id)
        outcome = _ingest(db, ws, None, dataset.name, data, dataset.primary_key)
        version = db.get(DatasetVersionRecord, outcome.dataset_version_id)
        return _Seeded(
            id=curated_id, version_no=version.version_no, review_status=version.review_status
        )

    return await uow.write(seed)


def _edit(row_pk, field: str, value) -> ReviewEditItem:
    return ReviewEditItem(row_pk=row_pk, field_name=field, old_value=None, new_value=value)


async def _diff(uow, ws: int, dataset_id: int, review_id: int | None = None, limit: int = 50):
    return await uow.read(curated_scripts.read_review_diff, ws, dataset_id, review_id, 0, limit)


def _approved_rows(db: Session, dataset_id: int) -> list[dict]:
    service = DatasetService(db)
    content = service.read_content(service.get(None, dataset_id), approved_only=True)
    return [dict(row) for row in content.rows or ()]


async def test_review_flow(env) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    curated = await _curated(uow, ws, user_id)
    page = await uow.read(curated_scripts.list_curated_page, ws, "", "pending_review", 1, 10, True)
    assert page.total == 1 and page.items[0].status == "pending_review"
    assert await uow.read(curated_scripts.list_curated_page, ws, "", "reviewed", 1, 10, False) == []

    diff = await _diff(uow, ws, curated.id)
    v1 = diff.review.id
    assert diff.review.status == "pending" and not diff.review.stale
    assert diff.pk == ["site_id"] and diff.row_pk_encoding == "plain-string"
    assert diff.current_row_pks == ["S1", "S2"] and diff.previous.version_no is None
    assert diff.delta.added_count == 2 and diff.delta.total_before == 0

    saved = await uow.write(
        curated_scripts.save_review_edits, ws, user_id, v1, [_edit("S1", "name", "北厂")]
    )
    assert saved.saved == 1
    edited = await _diff(uow, ws, curated.id)
    assert edited.current.rows[0]["name"] == "北厂"
    assert {row["name"] for row in edited.delta.added_sample} == {"北厂", "South Plant"}

    for item, code in [
        (_edit("S1", "site_id", "S9"), "primary_key_edit_forbidden"),
        (_edit("S1", "color", "red"), "review_unknown_field"),
        (_edit("S9", "name", "x"), "review_row_not_found"),
        (_edit("S1", "name", ""), "review_null_forbidden"),
    ]:
        with pytest.raises(AgentException) as error:
            await uow.write(curated_scripts.save_review_edits, ws, user_id, v1, [item])
        assert error.value.code == code
    with pytest.raises(AgentException) as unreviewed:
        await dataset_actions.export_curated(uow, ws, curated.id, "csv")
    assert unreviewed.value.code == "dataset_version_not_approved"
    assert (
        unreviewed.value.message == "当前数据版本 v1 尚未通过审核，不能用于普通生产导出或进入本体。"
    )

    decision = await uow.write(curated_scripts.approve_review, ws, user_id, v1, "")
    assert decision.status == "approved" and decision.mapping_dispatch.status == "queued"
    assert decision.mapping_dispatch.event_id is not None
    preview = await dataset_actions.preview_dataset(uow, ws, curated.id, 0, 10)
    assert preview.rows[0]["name"] == "北厂"
    content, filename, _ = await dataset_actions.export_curated(uow, ws, curated.id, "csv")
    assert filename == "sites_c.csv" and "北厂" in content.decode("utf-8-sig")
    with pytest.raises(AgentException) as reopened:
        await uow.write(curated_scripts.start_review, ws, curated.id)
    assert reopened.value.code == "review_version_already_decided"
    assert reopened.value.message.startswith("当前数据版本 v1 已通过，审核决定不可重开")

    # v2：上一已批准版本紧邻，审核影响取变更集，再叠加修正。
    await _version(uow, curated.id, V2, ws)
    second = await _diff(uow, ws, curated.id)
    v2 = second.review.id
    assert second.previous.version_no == 1 and second.previous.rows[0]["name"] == "北厂"
    delta = second.delta
    assert (delta.added_count, delta.updated_count, delta.deleted_count) == (1, 1, 1)
    assert delta.updated_sample[0]["before"]["name"] == "北厂"
    await uow.write(
        curated_scripts.save_review_edits,
        ws,
        user_id,
        v2,
        [_edit("S3", "name", "西厂"), _edit("S1", "region", "east2")],
    )
    patched = (await _diff(uow, ws, curated.id)).delta
    assert patched.added_sample[0]["name"] == "西厂"
    assert patched.updated_sample[0]["after"]["region"] == "east2"
    assert patched.updated_count == 1

    # v3 到来后 v2 过期：不能再编辑、批准。
    await _version(uow, curated.id, V3, ws)
    stale = await _diff(uow, ws, curated.id, v2)
    assert stale.review.stale and stale.review.latest_version_no == 3
    with pytest.raises(AgentException) as expired:
        await uow.write(curated_scripts.approve_review, ws, user_id, v2, "")
    assert expired.value.code == "review_version_stale"
    assert expired.value.details["latest_version_no"] == 3
    v3 = (await _diff(uow, ws, curated.id)).review.id
    rejected = await uow.write(curated_scripts.reject_review, ws, user_id, v3, "数据不对")
    assert rejected.status == "rejected"
    listed = await uow.read(curated_scripts.list_curated_page, ws, "", "reviewed", 1, 10, False)
    assert listed[0].status == "rejected"
    with pytest.raises(AgentException) as rejected_export:
        await dataset_actions.export_curated(uow, ws, curated.id, "xlsx")
    assert rejected_export.value.code == "dataset_version_rejected"

    # v4：上一已批准版本是 v1（v2 过期未审、v3 已驳回），整表比较。
    await _version(uow, curated.id, V4, ws)
    fourth = await _diff(uow, ws, curated.id)
    assert fourth.previous.version_no == 1
    delta = fourth.delta
    assert (delta.added_count, delta.updated_count, delta.deleted_count) == (1, 1, 1)
    assert delta.total_before == 2 and delta.total_after == 2
    # 正式读取（本体灌入、试跑）读最新已批准版本，按变更集倒推仍是批准时含修正的 v1。
    assert await uow.read(_approved_rows, curated.id) == [
        {"site_id": "S1", "name": "北厂", "region": "north"},
        {"site_id": "S2", "name": "South Plant", "region": "south"},
    ]


def _add_member(db: Session, workspace_id: int) -> int:
    suffix = uuid.uuid4().hex[:10]
    user = UserRecord(email=f"m-{suffix}@test.local", username=f"m-{suffix}", password="x")
    db.add(user)
    db.flush()
    db.add(
        WorkspaceMemberRecord(
            workspace_id=workspace_id, user_id=user.id, role="member", joined_at=datetime.now(UTC)
        )
    )
    db.flush()
    return user.id


async def test_permissions_delete_and_migration(env, published) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    member = await uow.write(_add_member, ws)
    curated = await _curated(uow, ws, user_id)
    v1 = (await _diff(uow, ws, curated.id)).review.id
    with pytest.raises(AgentException) as forbidden:
        await uow.write(curated_scripts.approve_review, ws, member, v1, "")
    assert forbidden.value.status_code == 403
    # 成员可以保存修正与提交迁移，但没有已批准版本时不能迁移。
    await uow.write(curated_scripts.save_review_edits, ws, member, v1, [_edit("S2", "region", "s")])
    with pytest.raises(AgentException) as unapproved:
        await dataset_actions.submit_migration(uow, ws, member, curated.id)
    assert unapproved.value.message == "该成品数据集尚无已审核通过的版本，不能迁移"

    await uow.write(curated_scripts.approve_review, ws, user_id, v1, "通过")
    await _version(uow, curated.id, V2, ws)  # v2 待审核：迁移只拷已批准的 v1
    job = await dataset_actions.submit_migration(uow, ws, member, curated.id)
    assert job.status == "queued" and job.progress == 5 and job.target_name == "sites_c（人工副本）"
    assert published == [("dataset.migrate", {"job_id": job.job_id})]
    await dataset_actions.handle_migration_message(uow, {"job_id": job.job_id})
    done = await uow.read(migration_scripts.read_migration, ws, member, job.job_id)
    assert done.status == "completed" and done.phase == "迁移完成" and done.progress == 100
    copy_id = done.result["id"]
    preview = await dataset_actions.preview_dataset(uow, ws, copy_id, 0, 10)
    assert preview.rows == [
        {"site_id": "S1", "name": "North Plant", "region": "north"},
        {"site_id": "S2", "name": "South Plant", "region": "s"},
    ]
    snapshot = await uow.read(dataset_scripts.read_manual_snapshot, ws, copy_id, "在线编辑", False)
    assert snapshot.primary_key == ("site_id",)
    assert all(item["source_key"] == item["name"] for item in snapshot.columns)
    # 重复消息直接确认；第二次迁移副本名加序号。
    await dataset_actions.handle_migration_message(uow, {"job_id": job.job_id})
    second = await dataset_actions.submit_migration(uow, ws, member, curated.id)
    assert second.target_name == "sites_c（人工副本 2）"
    jobs = await uow.read(migration_scripts.list_migrations, ws, member, 20)
    # 外层事务里 now() 不变，创建时间相同，只核对集合。
    assert {item.job_id for item in jobs} == {second.job_id, job.job_id}
    with pytest.raises(AgentException) as foreign:
        await uow.read(migration_scripts.read_migration, ws, user_id, job.job_id)
    assert foreign.value.status_code == 403

    async def broken(name: str, payload: dict, msg_id: str) -> None:
        raise TaskQueueUnavailable("down")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(task_queue, "publish", broken)
        with pytest.raises(AgentException) as down:
            await dataset_actions.submit_migration(uow, ws, member, curated.id)
    assert down.value.status_code == 503

    # 删除：成员无权；被本体映射引用时拦截；未引用的可删，物理表随之删除。
    with pytest.raises(AgentException) as member_delete:
        await uow.write(curated_scripts.delete_curated, ws, member, curated.id)
    assert member_delete.value.status_code == 403
    devices = await _curated(uow, ws, user_id, "devices_c", DEVICES, "device_id")
    await _bound_ontology(uow, ws, user_id, curated.id, devices.id)
    with pytest.raises(AgentException) as in_use:
        await uow.write(curated_scripts.delete_curated, ws, user_id, curated.id)
    assert in_use.value.code == "in_use" and in_use.value.status_code == 409
    assert in_use.value.details["pipelines"] == [] and in_use.value.details["mappings"]
    spare = await _curated(uow, ws, user_id, "spare_c")
    removed = await uow.write(curated_scripts.delete_curated, ws, user_id, spare.id)
    assert removed.status == "deleted"
    with pytest.raises(AgentException) as gone:
        await uow.read(curated_scripts.read_curated, ws, spare.id)
    assert gone.value.status_code == 404


@pytest.fixture
async def client(env, published):  # noqa: F811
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


async def test_curated_http(client) -> None:
    http, uow, (user_id, ws) = client
    curated = await _curated(uow, ws, user_id)
    listed = _data(await http.get("/api/curated?paginated=true&page=1&page_size=10"))
    assert listed["total"] == 1 and listed["items"][0]["id"] == curated.id
    assert _data(await http.get("/api/curated"))[0]["status"] == "pending_review"
    assert _data(await http.get(f"/api/curated/{curated.id}"))["name"] == "sites_c"
    started = _data(await http.post(f"/api/curated/{curated.id}/reviews"))
    review_id = started["review_id"]
    diff = _data(await http.get(f"/api/curated/{curated.id}/review-diff?limit=20&offset=0"))
    assert diff["review"]["id"] == review_id and diff["current"]["total"] == 2
    saved = _data(
        await http.post(
            f"/api/curated/reviews/{review_id}/edits",
            json={
                "edits": [
                    {
                        "row_pk": diff["current_row_pks"][0],
                        "field_name": "name",
                        "old_value": "North Plant",
                        "new_value": "北",
                    }
                ]
            },
        )
    )
    assert saved == {"saved": 1}
    approved = _data(await http.post(f"/api/curated/reviews/{review_id}/approve?notes="))
    assert approved["status"] == "approved" and approved["mapping_dispatch"]["status"] == "queued"
    exported = await http.get(f"/api/curated/{curated.id}/export?format=xlsx")
    assert exported.status_code == 200 and exported.content[:2] == b"PK"
    job = _data(
        await http.post("/api/datasets/migrations", json={"curated_dataset_id": curated.id})
    )
    assert job["target_name"] == "sites_c（人工副本）"
    jobs = _data(await http.get("/api/datasets/migrations?limit=20"))
    assert jobs[0]["job_id"] == job["job_id"]
    assert _data(await http.get(f"/api/datasets/migrations/{job['job_id']}"))["status"] == "queued"
    bad = await http.get("/api/curated/999999/review-diff")
    assert bad.status_code == 404
    assert _data(await http.delete(f"/api/curated/{curated.id}")) == {
        "status": "deleted",
        "id": curated.id,
    }
