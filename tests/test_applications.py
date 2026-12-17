"""验证应用源码校验和草稿接口。"""

import io
import stat
import zipfile
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from application import actions
from application.api import router
from application.repository import ApplicationRepository
from application.service import ApplicationService
from core.error_handlers import agent_error_handler, validation_error_handler
from core.errors import AgentException
from core.storage_names import application_preview_key
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from session.models import SessionContextRecord
from session.service import list_sessions
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord

pytestmark = pytest.mark.anyio


def source_zip(filename: str = "index.html") -> bytes:
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr("package.json", "{}")
        archive.writestr(filename, "<p>本体应用</p>")
    return data.getvalue()


@pytest.mark.parametrize("filename", ["../outside", "/outside", "node_modules/content.js"])
async def test_source_rejects_unsafe_zip(filename: str) -> None:
    with pytest.raises(AgentException) as error:
        await actions.validate_source(source_zip(filename))
    assert error.value.status_code == 422


async def test_source_rejects_symbolic_links() -> None:
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr("package.json", "{}")
        link = zipfile.ZipInfo("src/linked")
        link.create_system = 3
        link.external_attr = stat.S_IFLNK << 16
        archive.writestr(link, "../../outside")
    with pytest.raises(AgentException) as error:
        await actions.validate_source(data.getvalue())
    assert error.value.status_code == 422


async def test_version_lifecycle(postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch) -> None:
    db = postgres
    suffix = uuid4().hex
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="应用测试工作区")
    developer = UserRecord(username=suffix, email=f"{suffix}@example.test", password="fixture")
    db.add_all([workspace, developer])
    await db.flush()
    db.add(
        WorkspaceMemberRecord(
            workspace_id=workspace.id,
            user_id=developer.id,
            joined_at=datetime.now(UTC),
        )
    )
    await db.flush()
    domain = OntologyDomainRecord(workspace_id=workspace.id, name="测试")
    db.add(domain)
    await db.flush()
    ontology = OntologyRecord(workspace_id=workspace.id, domain_id=domain.id, name="订单")
    db.add(ontology)
    await db.flush()
    release = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v0",
        node_kind="release",
        lifecycle_status="released",
        snapshot_hash="0" * 64,
    )
    draft_node = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v0.1",
        node_kind="draft",
        lifecycle_status="editing",
        snapshot_hash="0" * 64,
    )
    db.add_all([release, draft_node])
    await db.flush()
    ontology.status = "published"
    ontology.current_release_id = release.id
    other = OntologyRecord(workspace_id=workspace.id, domain_id=domain.id, name="客户")
    db.add(other)
    await db.flush()
    customer = OntologyVersionRecord(
        ontology_id=other.id,
        version_number="v1",
        node_kind="release",
        lifecycle_status="released",
        snapshot_hash="1" * 64,
    )
    db.add(customer)
    await db.flush()
    other.status = "published"
    other.current_release_id = customer.id
    await db.flush()
    stored: dict[str, bytes] = {}

    async def put_object(key: str, data: bytes, content_type: str) -> None:
        assert content_type == "application/zip"
        stored[key] = data

    async def get_object(key: str) -> bytes:
        return stored[key]

    monkeypatch.setattr(actions.object_storage, "put_object", put_object)
    monkeypatch.setattr(actions.object_storage, "get_object", get_object)
    api = FastAPI()
    api.add_exception_handler(AgentException, agent_error_handler)
    api.add_exception_handler(RequestValidationError, validation_error_handler)
    api.include_router(router, prefix="/api/applications")
    api.dependency_overrides[get_db] = lambda: db
    active = SimpleNamespace(user_id=developer.id, workspace_id=workspace.id)
    api.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=active.user_id)
    api.dependency_overrides[get_current_workspace_id] = lambda: active.workspace_id

    async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
        root = "/api/applications"
        files = {"file": ("source.zip", source_zip(), "application/zip")}
        repo = ApplicationRepository(db)
        service = ApplicationService(db)
        ids = [str(release.id), str(customer.id)]
        create_input = {
            "name": " 订单应用 ",
            "description": "用于查看订单",
            "ontology_release_ids": ids,
        }
        schema = api.openapi()["paths"][root]["post"]["requestBody"]
        assert set(schema["content"]) == {"application/json"}
        for invalid in [[], [str(draft_node.id)], ids + ids, [str(uuid4())]]:
            response = await client.post(
                root, json={**create_input, "ontology_release_ids": invalid}
            )
            assert response.status_code == 422, response.text
        assert (await client.post(root, data=create_input, files=files)).status_code == 422
        created = await client.post(root, json=create_input)
        assert created.status_code == 201, created.text
        application = created.json()["data"]
        assert application["name"] == "订单应用"
        assert application["edit_sequence"] == 0
        assert len(application["ontology_bindings"]) == 2
        assert application["current_version_id"] is None
        application_id = UUID(application["id"])
        path = f"{root}/{application_id}"
        versions = f"{path}/versions"
        first = application["application_version_id"]
        for item in [ontology, other]:
            page = await client.get(root, params={"ontology_id": str(item.id)})
            assert page.json()["data"]["items"] == [application], page.text
        assert (await client.get(path)).json()["data"] == application
        version_path = f"{versions}/{first}"
        session = await client.post(f"{version_path}/development-sessions")
        assert session.status_code == 201, session.text
        assert "application_version_number" not in session.json()["data"]["metadata"]
        context = await db.scalar(
            select(SessionContextRecord).where(
                SessionContextRecord.session_id == UUID(session.json()["data"]["id"])
            )
        )
        assert str(context.target_id) == first
        assert context.target_kind == "application_version"
        assert (await client.get(f"{version_path}/runtime")).json()["data"]["source_ready"]
        draft = (await client.get(f"{version_path}/draft")).json()["data"]
        assert draft["id"] == first
        assert draft["build_id"] == application["build_id"]
        assert len(stored) == 1
        assert (await client.post(f"{version_path}/develop", json={})).status_code == 409
        assert (
            await client.post(
                f"{version_path}/sources", files={"file": ("x.zip", source_zip("deno.json"))}
            )
        ).status_code == 422
        grant = AsyncMock(return_value=True)
        monkeypatch.setattr(actions, "source_grant", grant)
        upload = await client.post(f"{version_path}/sources", files=files)
        assert upload.status_code == 201, upload.text
        source_id = upload.json()["data"]["id"]
        payload = {
            "expected_edit_sequence": 0,
            "source_artifact_id": source_id,
            "template_release_id": draft["template_release_id"],
            "ontology_release_ids": ids,
            "definition": draft["definition"],
        }
        grant.return_value = False
        assert (await client.put(f"{version_path}/draft", json=payload)).status_code == 403
        grant.return_value = True
        initial = await repo.claim_build("node-a", 90, UUID(application["build_id"]))
        saved = await client.put(f"{version_path}/draft", json=payload)
        assert saved.status_code == 200, saved.text
        assert not await repo.fail_build(initial, "failed", "迟到")
        assert saved.json()["data"]["id"] == first
        assert saved.json()["data"]["edit_sequence"] == 1
        stale = await client.put(f"{version_path}/draft", json=payload)
        assert stale.status_code == 409, stale.text
        assert (await client.get(versions)).json()["data"]["total"] == 1

        async def ready(record):
            build = UUID(record["build_id"])
            claim = await repo.claim_build("node-b", 90, build)
            assert claim and claim.application_version_id == UUID(record["id"])
            assert await repo.claim_build("node-c", 90, build) is None
            preview = source_zip()
            digest = sha256(preview).hexdigest()
            key = application_preview_key(digest)
            output = await repo.register_artifact("frontend", digest, key, len(preview))
            stored[key] = preview
            assert await repo.complete_build(claim, output.id)
            result = await client.post(f"{path}/builds/{build}/confirm", json={"success": True})
            assert result.status_code == 200, result.text
            assert result.json()["data"]["active_build_id"] == str(build)

        async def publish(record, number, expected):
            request = {
                "application_version_id": record["id"],
                "expected_edit_sequence": record["edit_sequence"],
                "build_id": record["build_id"],
                "version_number": number,
                "visibility": "workspace",
                "expected_current_version_id": expected,
                "client_request_id": str(uuid4()),
            }
            response = await client.post(f"{path}/publish", json=request)
            assert response.status_code == 200, response.text
            assert (await client.post(f"{path}/publish", json=request)).json()[
                "data"
            ] == response.json()["data"]
            assert (
                await client.post(f"{path}/publish", json={**request, "visibility": "private"})
            ).status_code == 409

        first_saved = saved.json()["data"]
        await ready(first_saved)
        await publish(first_saved, "1.0.0", None)
        sessions = await list_sessions(db, developer.id, workspace.id)
        assert sessions[0].metadata["application_version_number"] == "1.0.0"
        assert (await client.put(f"{version_path}/draft", json=payload)).status_code == 409

        async def branch(base, number):
            response = await client.post(
                f"{versions}/{base}/develop", json={"version_number": number}
            )
            assert response.status_code == 201, response.text
            draft = response.json()["data"]
            assert draft["base_version_id"] == base
            assert draft["edit_sequence"] == 0
            assert draft["source_artifact_id"] == source_id
            return draft

        second = await branch(first, "1.2.0")
        await ready(second)
        await publish(second, "1.2.0", first)
        parallel = await branch(second["id"], "1.3.0")
        created_session = await client.post(f"{versions}/{parallel['id']}/development-sessions")
        assert created_session.json()["data"]["metadata"]["application_version_number"] == "1.3.0"
        assert not await service.session_version_numbers(
            workspace.id, uuid4(), {UUID(parallel["id"])}
        )
        new = await branch(first, "2.0.0")
        await ready(parallel)
        await ready(new)
        updated = await service.save_development_source(
            workspace.id,
            developer.id,
            application_id,
            UUID(parallel["id"]),
            0,
            source_zip("src/custom.ts"),
            ontology_release_ids=[release.id],
        )
        assert len(updated.ontology_bindings) == 1
        assert updated.edit_sequence == 1
        failed = await repo.claim_build("node-c", 90, updated.build_id)
        diagnostics = [
            {
                "phase": "checking",
                "severity": "error",
                "stream": "stderr",
                "path": "src/App.tsx",
                "line": 12,
                "column": 8,
                "code": "TS2322",
                "message": "类型不匹配",
                "excerpt": "const value: number = 'text'",
            }
        ]
        assert failed is not None
        assert await repo.fail_build(failed, "check_failed", "类型检查失败", diagnostics)
        build_response = await client.get(f"{path}/builds/{updated.build_id}")
        assert build_response.status_code == 200, build_response.text
        assert build_response.json()["data"]["diagnostics"] == diagnostics
        runtime_response = await client.get(f"{versions}/{updated.id}/runtime")
        assert runtime_response.status_code == 200, runtime_response.text
        assert runtime_response.json()["data"]["latest_build"]["diagnostics"] == diagnostics
        preview = await repo.get_runtime(updated.id)
        assert preview.status == "failed"
        assert str(preview.active_build_id) == parallel["build_id"]
        await publish(new, "2.0.0", second["id"])
        revert = {
            "expected_current_version_id": new["id"],
            "client_request_id": str(uuid4()),
            "reason": "测试回滚",
        }
        rollback_path = f"{versions}/{second['id']}/rollback"
        rolled = await client.post(rollback_path, json=revert)
        assert rolled.status_code == 200, rolled.text
        assert (await client.post(rollback_path, json=revert)).json()["data"] == rolled.json()[
            "data"
        ]
        assert (await client.get(path)).json()["data"]["current_version_id"] == second["id"]
        assert (await client.get(f"{path}/release-events")).json()["data"]["total"] == 4
        assert (await client.get(f"{versions}/{updated.id}/draft")).json()[
            "data"
        ] == updated.model_dump(mode="json")
        retry = await client.post(f"{path}/builds/{updated.build_id}/retry")
        assert retry.status_code == 202, retry.text
        assert retry.json()["data"]["id"] != str(updated.build_id)
        active.user_id = uuid4()
        visible = await client.get(versions)
        assert visible.json()["data"]["total"] == 1
        assert visible.json()["data"]["items"][0]["id"] == second["id"]
        assert (await client.get(f"{versions}/{updated.id}")).status_code == 404
        assert (await client.get(f"{versions}/{updated.id}/draft")).status_code == 404
        assert (await client.get(f"{path}/release-events")).status_code == 403
        active.workspace_id = uuid4()
        assert (await client.get(path)).status_code == 404
