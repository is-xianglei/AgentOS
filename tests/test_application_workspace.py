"""真实 PostgreSQL 租约与草稿保存事务，模拟 Cube、MinIO 和消息总线。"""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateSchema, CreateTable, DropSchema

from application import actions, service, workspace
from application.models import (
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionOntologyBindingRecord,
    ApplicationVersionRecord,
    ApplicationWorkspaceRecord,
)
from application.repository import ApplicationRepository
from application.service import ApplicationDevelopmentContext, ApplicationService
from application.workspace_actions import WORKSPACE_PROJECT
from application.workspace_service import WorkspaceLease, WorkspaceService
from authorization.service import AuthorizationService
from core import object_storage
from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver, SessionSandbox
from harness.bootstrap import builtin_harness
from harness.domain.sandbox import (
    CommandSpec,
    CommandState,
    CommandView,
    DriverCapabilities,
    EgressPolicy,
    SandboxGone,
    SandboxRef,
    SandboxSpec,
    SandboxUnavailable,
    SandboxUser,
)
from harness.domain.tool import ToolCaller, ToolContext
from ontology.service import OntologyService, ReleaseContract, ReleaseRef
from runtime.turn_config import TurnConfiguration
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionRecord,
    SessionTurnRecord,
)
from workspace.service import WorkspaceService as MembershipService

_DEVELOPMENT = TurnConfiguration.for_lead(
    None, tools=builtin_harness().tools, subagents=None,
    context_kind=APPLICATION_DEVELOPMENT_KIND, context_id=uuid4(),
)
_TOOLS = {tool.name: tool for tool in _DEVELOPMENT.tools.tools}
_INITIAL = {"package.json": b"{}", "index.html": b"fixed", "src/App.tsx": b"before"}
_OWNER, _TENANT = uuid4(), uuid4()
_ONTOLOGY, _RELEASE = uuid4(), uuid4()
_MODELS = (
    SessionRecord, SessionContextRecord, SessionTurnRecord, ApplicationRecord,
    ApplicationVersionRecord, ApplicationTemplateReleaseRecord, ApplicationArtifactRecord,
    ApplicationVersionOntologyBindingRecord, ApplicationBuildRecord, ApplicationRuntimeRecord,
    ApplicationWorkspaceRecord,
)


@dataclass(frozen=True)
class Draft:
    target: ApplicationDevelopmentContext
    session_id: UUID
    turn_id: UUID
    context_id: UUID


@asynccontextmanager
async def _database(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    schema = f"draft_workspace_{uuid4().hex}"
    engine = create_async_engine(url, connect_args=connect_args(settings, application_name=schema))
    mapping = {"application": schema, "runtime": schema}
    sessions = async_sessionmaker(
        engine.execution_options(schema_translate_map=mapping),
        expire_on_commit=False,
        autoflush=False,
    )
    monkeypatch.setattr(workspace, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(AuthorizationService, "allowed", AsyncMock(return_value=False))
    monkeypatch.setattr(MembershipService, "is_active_member", AsyncMock(return_value=True))
    ref = ReleaseRef(_ONTOLOGY, _RELEASE, "1", None, "业务")
    contract = ReleaseContract(_ONTOLOGY, _RELEASE, "1", {}, _RELEASE, {})
    details = AsyncMock(return_value={_RELEASE: ref})
    contracts = AsyncMock(return_value={_RELEASE: contract})
    monkeypatch.setattr(OntologyService, "release_details", details)
    monkeypatch.setattr(OntologyService, "release_contracts", contracts)
    monkeypatch.setattr(service, "defer_task", Mock())
    try:
        async with sessions.begin() as setup:
            await setup.execute(CreateSchema(schema))
            for model in _MODELS:
                table = model.__table__
                await setup.execute(CreateTable(table, include_foreign_key_constraints=[]))
            for index in ApplicationWorkspaceRecord.__table__.indexes:
                await setup.execute(CreateIndex(index))
        try:
            yield sessions
        finally:
            async with engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


async def _draft(db: AsyncSession, *, application_id: UUID | None = None) -> Draft:
    if application_id is None:
        application_id = uuid4()
        app = ApplicationRecord(
            id=application_id, workspace_id=_TENANT, developer_user_id=_OWNER, name="订单分析",
        )
        db.add(app)
    source = await actions.validate_source(actions._archive(_INITIAL))
    record = await ApplicationRepository(db).register_artifact(
        "source", source.digest, source.key, source.size
    )
    template = ApplicationTemplateReleaseRecord(
        id=uuid4(), template_name=uuid4().hex, version_number="1.0.0", sandbox_template_id="pinned",
        image_digest="test", source_artifact_id=record.id, runtime_sdk_version="1.0.0",
        toolchain={"sdk_sha256": "1" * 64}, protected_files=["index.html"],
        published_at=datetime.now(UTC),
    )
    draft = ApplicationVersionRecord(
        id=uuid4(), application_id=application_id, template_release_id=template.id,
        source_artifact_id=record.id, edit_sequence=1,
    )
    session = SessionRecord(id=uuid4(), user_id=_OWNER, workspace_id=_TENANT)
    context = SessionContextRecord(
        id=uuid4(), session_id=session.id, kind=APPLICATION_DEVELOPMENT_KIND,
        target_kind=APPLICATION_TARGET_KIND, target_id=draft.id,
        state={"expected_edit_sequence": 1},
    )
    turn = SessionTurnRecord(
        id=uuid4(), session_id=session.id, context_id=context.id, started_message_id=uuid4(),
        user_id=_OWNER, workspace_id=_TENANT,
    )
    binding = ApplicationVersionOntologyBindingRecord(
        application_version_id=draft.id, ontology_release_id=_RELEASE,
    )
    db.add_all([template, draft, session, context, turn, binding])
    await db.flush()
    target = await ApplicationService(db).get_development_context(
        _TENANT, _OWNER, application_id, draft.id
    )
    return Draft(target, session.id, turn.id, context.id)


class _Cluster:
    """实例和卷各有独立寿命，销毁计算实例后只能从原卷看到未保存改动。"""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.driver = AsyncMock(spec=SandboxDriver)
        self.driver.name = "cube"
        self.driver.capabilities = DriverCapabilities(True, True, True, True, True, True)
        self.driver.ensure_volume.side_effect = self.ensure
        self.driver.create.side_effect = self.create
        self.driver.resume_workspace.side_effect = self.resume
        self.driver.read_file.side_effect = self.read
        self.driver.destroy.side_effect = self.destroy
        self.driver.destroy_volume.side_effect = self.destroy_volume
        self.driver.inventory.return_value = []
        self.config = SandboxConfig(
            SandboxSpec("deployment", 900, EgressPolicy(False)), "test", 120, 20, 2, 5,
            30, 60, 1024, 10485760, 10,
        )
        self.mounts: dict[str, str] = {}
        self.volumes: dict[str, dict[str, bytes]] = {}
        self.storage: dict[str, bytes] = {}
        self.prepare = AsyncMock(side_effect=self.initialize)
        self.dependencies = AsyncMock(return_value=True)
        self.status = AsyncMock(return_value="ready")
        monkeypatch.setattr(workspace, "prepare_workspace", self.prepare)
        monkeypatch.setattr(workspace, "prepare_dependencies", self.dependencies)
        monkeypatch.setattr(workspace, "workspace_status", self.status)
        monkeypatch.setattr(workspace, "check_workspace_path", AsyncMock())
        monkeypatch.setattr(workspace, "write_workspace_file", self.write)
        monkeypatch.setattr(workspace, "snapshot_workspace", self.snapshot)
        monkeypatch.setattr(object_storage, "get_object", AsyncMock(side_effect=self.download))
        monkeypatch.setattr(object_storage, "put_object", AsyncMock(side_effect=self.upload))

    async def download(self, key: str) -> bytes:
        return self.storage.get(key, actions._archive(_INITIAL))

    async def upload(self, key: str, data: bytes, media_type: str) -> None:
        assert media_type == "application/zip"
        self.storage[key] = data

    async def ensure(self, volume_id: str, *, create: bool) -> None:
        if create:
            self.volumes.setdefault(volume_id, {})
        elif volume_id not in self.volumes:
            raise SandboxUnavailable("原卷缺失")

    async def create(self, spec: SandboxSpec) -> SandboxRef:
        assert spec.template_ref == self.config.spec.template_ref
        assert spec.volume_id in self.volumes
        assert spec.volume_id == spec.label_map()["agentos-draft-volume"]
        ref = SandboxRef("cube", uuid4().hex)
        self.mounts[ref.external_id] = spec.volume_id
        return ref

    async def resume(self, ref: SandboxRef) -> SandboxRef:
        if ref.external_id not in self.mounts:
            raise SandboxGone("沙箱已回收")
        return ref

    async def destroy(self, ref: SandboxRef) -> None:
        self.mounts.pop(ref.external_id, None)

    async def destroy_volume(self, volume_id: str) -> None:
        assert volume_id not in self.mounts.values()
        self.volumes.pop(volume_id, None)

    async def initialize(
        self, driver: SandboxDriver, ref: SandboxRef, *, source: bytes | None, **kwargs: object
    ) -> None:
        volume = self.volumes[self.mounts[ref.external_id]]
        if source is None:
            assert volume
        else:
            assert not volume
            volume.update(actions.read_editable_source(source, ()))

    async def read(
        self, ref: SandboxRef, path: str, *, run_as: SandboxUser, max_bytes: int,
    ) -> bytes:
        assert run_as == SandboxUser.AGENT_RO
        relative = PurePosixPath(path).relative_to(WORKSPACE_PROJECT)
        return self.volumes[self.mounts[ref.external_id]][str(relative)]

    async def write(
        self, driver: SandboxDriver, ref: SandboxRef, path: str, data: bytes, *, timeout: int
    ) -> None:
        relative = PurePosixPath(path).relative_to(WORKSPACE_PROJECT)
        self.volumes[self.mounts[ref.external_id]][str(relative)] = data

    async def snapshot(self, driver: SandboxDriver, ref: SandboxRef, *, timeout: int) -> bytes:
        return actions._archive(self.volumes[self.mounts[ref.external_id]])

    def context(self, db: AsyncSession, draft: Draft) -> ToolContext:
        async def resources() -> tuple[SandboxDriver, SandboxConfig]:
            await db.commit()
            return self.driver, self.config

        sandbox = AsyncMock(spec=SessionSandbox)
        sandbox.development_resources = resources
        return ToolContext(
            session_id=draft.session_id, turn_id=draft.turn_id,
            workspace_id=_TENANT, user_id=_OWNER,
            profile="lead", db=db, call=ToolCaller.lead(draft.turn_id).key(uuid4().hex),
            sandbox=sandbox,
        )


def test_builtin_skill_checks_pinned_turn_without_opening_a_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                draft = await _draft(db)
                other = await _draft(db)
            async with sessions() as db:
                ctx = cluster.context(db, draft)
                status = await _TOOLS["application_describe_draft"].execute({}, ctx)
                data = json.loads(status.text)
                assert data["template_version"] == data["runtime_sdk_version"] == "1.0.0"
                assert "ui_skill" not in data and "application-development" not in status.text
                entry = await _TOOLS["Skill"].execute({"name": "application-development"}, ctx)
                assert "rules/preview.md" in entry.text
                args = {"skill_name": "application-development", "relative_path": "rules/preview.md"}
                resource = await _TOOLS["SkillResource"].execute(args, ctx)
                assert "1.0.0" in resource.text
                mismatched = replace(ctx, session_id=other.session_id)
                with pytest.raises(AgentException) as stale:
                    await _TOOLS["SkillResource"].execute(args, mismatched)
                assert stale.value.error_code == "application_context_stale"
                assert not db.new and not db.dirty
                cluster.driver.create.assert_not_awaited()

    asyncio.run(run())


def test_workspace_recovers_unsaved_files_and_archives_the_saved_revision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                draft = await _draft(db)
            version_id = draft.target.application_version_id
            async with sessions() as db:
                ctx = cluster.context(db, draft)
                change = {"file_path": "src/App.tsx", "old_string": "before", "new_string": "after"}
                result = await _TOOLS["Edit"].execute(change, ctx)
                assert "已编辑文件" in result.text
                assert not db.in_transaction()
                assert await ApplicationService(db).workspace_dirty(version_id)
                with pytest.raises(AgentException, match="未保存"):
                    await ApplicationService(db)._retire_workspace(version_id)
                await db.rollback()
                assert not cluster.storage
                # 停顿期间没有工具租约。模拟平台彻底销毁实例，独立卷与草稿基线不变。
                cluster.mounts.clear()
                new_spec = replace(cluster.config.spec, template_ref="replacement")
                cluster.config = replace(cluster.config, spec=new_spec)
                result = await _TOOLS["Read"].execute({"file_path": "src/App.tsx"}, ctx)
                assert "after" in result.text and "before" not in result.text
                assert cluster.driver.create.await_count == 2
                assert len(cluster.volumes) == 1
                assert cluster.dependencies.await_count == 2
                assert all(call.kwargs["offline"] for call in cluster.dependencies.await_args_list)
                assert cluster.prepare.await_args.kwargs["source"] is None
                assert cluster.prepare.await_args.kwargs["protected_files"] == ("index.html",)
                assert cluster.driver.create.await_args.args[0].template_ref == "replacement"
                assert object_storage.get_object.await_count == 1
                assert cluster.driver.ensure_volume.await_args.kwargs == {"create": False}
                for path in ("../elsewhere", "/etc/hosts", "index.html"):
                    with pytest.raises(AgentException):
                        await _TOOLS["Write"].execute({"file_path": path, "content": "x"}, ctx)
                # 制品上传失败不允许更新版本、清除卷内改动或生成新的构建。
                with monkeypatch.context() as failed:
                    failure = AsyncMock(side_effect=object_storage.ObjectStorageUnavailable("失败"))
                    failed.setattr(object_storage, "put_object", failure)
                    with pytest.raises(AgentException, match="存储暂不可用"):
                        await _TOOLS["application_save_draft"].execute({}, ctx)
                assert await ApplicationService(db).workspace_dirty(version_id)
                assert await db.scalar(select(ApplicationBuildRecord)) is None
                response = await _TOOLS["application_save_draft"].execute({}, ctx)
                saved = json.loads(response.text)
                assert saved["changed_paths"] == ["src/App.tsx"]
                assert saved["expected_edit_sequence"] == 2
                # 外层事务尚未提交时，其他连接仍能看到未保存标记。
                async with sessions() as other:
                    assert await ApplicationService(other).workspace_dirty(version_id)
                await db.commit()
                assert not await ApplicationService(db).workspace_dirty(version_id)
                context = await db.get(SessionContextRecord, draft.context_id)
                assert context.state == {"expected_edit_sequence": 2}
                build = await db.get(ApplicationBuildRecord, UUID(saved["build_id"]))
                assert build.status == "queued" and build.edit_sequence == 2
                assert build.application_version_id == version_id
                assert build.runtime_template_ref is None
                claim, _ = await ApplicationService(db).claim_build(
                    "worker", 90, build.id, runtime_template_ref="replacement"
                )
                assert claim is not None
                await db.refresh(build)
                assert build.runtime_template_ref == "replacement"
                archived = next(iter(cluster.storage.values()))
                assert actions.read_editable_source(archived, ())["src/App.tsx"] == b"after"
                service.defer_task.assert_called_once()
                await ApplicationService(db)._retire_workspace(version_id)
                await workspace.cleanup_workspaces(cluster.driver)
                assert cluster.volumes
                await db.commit()
                await workspace.cleanup_workspaces(cluster.driver)
                assert not cluster.mounts and not cluster.volumes
                records = select(ApplicationWorkspaceRecord).execution_options(include_deleted=True)
                row = await db.scalar(records)
                assert row.is_deleted and row.cleaned_at and row.sandbox_id is None
                await workspace.cleanup_workspaces(cluster.driver)
                cluster.driver.destroy_volume.assert_awaited_once()

    asyncio.run(run())


def test_concurrent_tabs_recover_their_own_copy_of_the_same_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)
    path = "src/App.tsx"

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                first = await _draft(db)
                second = await _draft(db)
                third = await _draft(db, application_id=first.target.application_id)
            drafts = (first, second, third)

            async def write(draft: Draft) -> None:
                async with sessions() as db:
                    ctx = cluster.context(db, draft)
                    args = {"file_path": path, "content": str(draft.target.application_version_id)}
                    result = await _TOOLS["Write"].execute(args, ctx)
                    assert path in result.text

            async def read(draft: Draft) -> None:
                async with sessions() as db:
                    ctx = cluster.context(db, draft)
                    result = await _TOOLS["Read"].execute({"file_path": path}, ctx)
                    version_id = draft.target.application_version_id
                    assert result.text.splitlines()[-1] == f"1\t{version_id}"
                    assert await ApplicationService(db).workspace_dirty(version_id)

            await asyncio.gather(*(write(draft) for draft in drafts))
            original_volumes = set(cluster.mounts.values())
            assert len(original_volumes) == 3
            cluster.mounts.clear()
            await asyncio.gather(*(read(draft) for draft in reversed(drafts)))
            assert set(cluster.mounts.values()) == original_volumes
            assert cluster.driver.create.await_count == 6
            assert object_storage.get_object.await_count == 3
            object_storage.put_object.assert_not_awaited()

    asyncio.run(run())


def test_workspace_serializes_each_draft_and_protects_waiting_sessions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                a = await _draft(db)
                b = await _draft(db)

            async def claim(draft: Draft) -> WorkspaceLease:
                async with sessions.begin() as db:
                    return await WorkspaceService(db).claim(
                        draft.target, _TENANT, _OWNER, draft.session_id, write=True
                    )

            first, second, third = await asyncio.gather(
                claim(a), claim(a), claim(b), return_exceptions=True
            )
            failed = first if isinstance(first, AgentException) else second
            lease = second if failed is first else first
            assert isinstance(lease, WorkspaceLease) and isinstance(third, WorkspaceLease)
            assert isinstance(failed, AgentException)
            assert failed.error_code == "application_workspace_busy"
            assert lease.volume_id != third.volume_id
            async with sessions.begin() as db:
                manager = WorkspaceService(db)
                await manager.renew(lease)
            async with sessions.begin() as db:
                await WorkspaceService(db).begin_write(lease)
            async with sessions.begin() as db:
                await WorkspaceService(db).finish(lease, interrupted=False)
                turn = await db.get(SessionTurnRecord, a.turn_id)
                turn.status = "awaiting_interaction"
            another = replace(a, session_id=uuid4())
            with pytest.raises(AgentException, match="另一开发会话"):
                await claim(another)
            async with sessions.begin() as db:
                turn = await db.get(SessionTurnRecord, a.turn_id)
                turn.status = "interrupted"
            successor = await claim(another)
            assert successor.id == lease.id and successor.dirty
            assert successor.operation_id != lease.operation_id
            async with sessions.begin() as db:
                with pytest.raises(AgentException, match="操作已过期"):
                    await WorkspaceService(db).finish(lease, interrupted=False)
                await WorkspaceService(db).finish(successor, interrupted=True)
            recovered = await claim(another)
            assert recovered.interrupted and recovered.volume_id == lease.volume_id
            async with sessions.begin() as db:
                await WorkspaceService(db).finish(recovered, interrupted=False)
            stale = replace(a.target, edit_sequence=0)
            with pytest.raises(AgentException, match="其他会话修改"):
                await claim(replace(a, target=stale))

    asyncio.run(run())


def test_workspace_timeout_missing_volume_and_cleanup_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                draft = await _draft(db)
            version_id = draft.target.application_version_id
            async with sessions() as db:
                ctx = cluster.context(db, draft)
                async with workspace.open_workspace(ctx, draft.target, write=False) as disk:
                    ref = disk.ref
                    volume_id = disk.lease.volume_id
                cluster.driver.resume_workspace.side_effect = SandboxUnavailable("超时")
                with pytest.raises(AgentException, match="暂不可用"):
                    async with workspace.open_workspace(ctx, draft.target, write=False):
                        pytest.fail("超时不能重建")
                cluster.driver.destroy.assert_not_awaited()
                cluster.driver.create.assert_awaited_once()
                cluster.driver.resume_workspace.side_effect = cluster.resume
                cluster.mounts.clear()
                volume = cluster.volumes.pop(volume_id)
                with pytest.raises(AgentException, match="暂不可用"):
                    async with workspace.open_workspace(ctx, draft.target, write=False):
                        pytest.fail("卷丢失不得新建空卷")
                assert cluster.driver.ensure_volume.await_args.kwargs == {"create": False}
                cluster.driver.create.assert_awaited_once()
                cluster.volumes[volume_id] = volume
                async with workspace.open_workspace(ctx, draft.target, write=True) as disk:
                    assert disk.ref != ref and disk.lease.volume_id == volume_id
                    disk.interrupted = True
                async with workspace.open_workspace(ctx, draft.target, write=False) as recovered:
                    assert recovered.lease.interrupted and recovered.lease.volume_id == volume_id
                    assert recovered.ref != disk.ref
                cluster.driver.destroy.assert_awaited_once_with(disk.ref)
                await ApplicationService(db).delete_application(
                    _TENANT, _OWNER, draft.target.application_id
                )
                await db.commit()
                cluster.driver.destroy_volume.side_effect = SandboxUnavailable("尚未卸载")
                await workspace.cleanup_workspaces(cluster.driver)
                assert volume_id in cluster.volumes
                expiry = datetime.now(UTC) - timedelta(seconds=1)
                expire = update(ApplicationWorkspaceRecord).where(
                    ApplicationWorkspaceRecord.application_version_id == version_id
                ).values(operation_deadline=expiry)
                await db.execute(expire)
                await db.commit()
                cluster.driver.destroy_volume.side_effect = cluster.destroy_volume
                await workspace.cleanup_workspaces(cluster.driver)
                assert not cluster.volumes

    asyncio.run(run())


def test_only_confirmed_legacy_workspace_is_replaced_and_keeps_dirty_volume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                draft = await _draft(db)
            async with sessions() as db:
                ctx = cluster.context(db, draft)
                await _TOOLS["Write"].execute({"file_path": "draft.ts", "content": "pending"}, ctx)
                (previous,) = cluster.mounts
                cluster.status.side_effect = SandboxUnavailable("无法确认挂载状态")
                with pytest.raises(AgentException, match="暂不可用"):
                    await _TOOLS["Read"].execute({"file_path": "draft.ts"}, ctx)
                cluster.driver.destroy.assert_not_awaited()
                cluster.status.side_effect = None
                cluster.status.return_value = "legacy"
                result = await _TOOLS["Read"].execute({"file_path": "draft.ts"}, ctx)
                assert "pending" in result.text
                cluster.driver.destroy.assert_awaited_once_with(SandboxRef("cube", previous))
                cluster.driver.destroy_volume.assert_not_awaited()
                assert previous not in cluster.mounts and len(cluster.volumes) == 1
                assert cluster.prepare.await_args.kwargs["source"] is None
                assert cluster.dependencies.await_count == 2
                assert await ApplicationService(db).workspace_dirty(
                    draft.target.application_version_id
                )

    asyncio.run(run())


@pytest.mark.parametrize(
    "egress",
    [EgressPolicy(False), EgressPolicy(True), EgressPolicy(False, ("packages.example",))],
)
def test_dependencies_refresh_only_before_bash_and_allow_repair_after_failure(
    monkeypatch: pytest.MonkeyPatch, egress: EgressPolicy,
) -> None:
    cluster = _Cluster(monkeypatch)
    cluster.config = replace(cluster.config, spec=replace(cluster.config.spec, egress=egress))
    cluster.dependencies.return_value = False
    view = CommandView(uuid4(), "pwd", CommandState.EXITED, 0, None, False, 2, "result")
    command = AsyncMock(return_value=view)
    monkeypatch.setattr(workspace, "run_workspace_command", command)
    monkeypatch.setattr(workspace, "workspace_digest", AsyncMock(return_value="same"))

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                draft = await _draft(db)
            async with sessions() as db:
                ctx = cluster.context(db, draft)
                args = {"command": "pwd", "timeout": 2}
                result = await _TOOLS["Bash"].execute(args, ctx)
                assert "未能自动准备依赖" in result.text and "result" in result.text
                assert command.await_args.args[2].timeout_seconds == 2
                offline = not (egress.allow_internet or egress.allow_out)
                attempts = [call.kwargs["offline"] for call in cluster.dependencies.await_args_list]
                assert attempts == ([True] if offline else [True, False])
                assert not await ApplicationService(db).workspace_dirty(
                    draft.target.application_version_id
                )
                cluster.dependencies.reset_mock()
                cluster.status.return_value = "invalid"
                result = await _TOOLS["Bash"].execute(args, ctx)
                assert "未能自动准备依赖" in result.text
                change = {"file_path": "package.json", "content": '{"name":"new"}'}
                await _TOOLS["Write"].execute(change, ctx)
                cluster.status.return_value = "missing"
                await _TOOLS["Read"].execute({"file_path": "package.json"}, ctx)
                cluster.dependencies.assert_not_awaited()
                cluster.dependencies.return_value = True
                result = await _TOOLS["Bash"].execute(args, ctx)
                assert "未能自动准备依赖" not in result.text
                cluster.dependencies.assert_awaited_once()
                assert cluster.dependencies.await_args.kwargs == {
                    "offline": offline, "timeout": cluster.config.default_timeout_seconds,
                }
                cluster.status.return_value = "ready"
                await _TOOLS["Bash"].execute(args, ctx)
                cluster.dependencies.assert_awaited_once()
                assert command.await_count == 4
                cluster.status.return_value = "missing"
                cluster.dependencies.side_effect = SandboxUnavailable("安装回执丢失")
                with pytest.raises(AgentException, match="暂不可用"):
                    await _TOOLS["Bash"].execute(args, ctx)
                assert command.await_count == 4
                cluster.dependencies.side_effect = None
                async with workspace.open_workspace(ctx, draft.target, write=False) as disk:
                    assert disk.lease.interrupted and disk.lease.dirty
                    assert await disk.read_file("package.json") == b'{"name":"new"}'

    asyncio.run(run())


def test_bash_marks_only_changed_or_uncertain_work_as_unsaved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)
    digest = AsyncMock(side_effect=["a", "a", "a", "b", "a", "a"])
    monkeypatch.setattr(workspace, "workspace_digest", digest)

    async def command(
        driver: SandboxDriver, ref: SandboxRef, spec: CommandSpec, *, output_limit: int
    ) -> CommandView:
        assert driver is cluster.driver and spec.cwd == WORKSPACE_PROJECT
        assert spec.run_as == SandboxUser.AGENT
        state = CommandState.EXITED
        if spec.script == "touch changed.ts":
            cluster.volumes[cluster.mounts[ref.external_id]]["changed.ts"] = b""
        elif spec.script == "sleep 100":
            state = CommandState.TIMED_OUT
        elif spec.script == "echo interrupted":
            raise SandboxUnavailable("命令回执丢失")
        return CommandView(
            spec.command_id, spec.script, state, 0, None, False, spec.timeout_seconds,
        )

    monkeypatch.setattr(workspace, "run_workspace_command", command)

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                draft = await _draft(db)
                timed_out = await _draft(db)
                interrupted = await _draft(db)
            async with sessions() as db:
                ctx = cluster.context(db, draft)
                version_id = draft.target.application_version_id
                status = await _TOOLS["application_describe_draft"].execute({}, ctx)
                assert not json.loads(status.text)["has_unsaved_changes"]
                cluster.driver.create.assert_not_awaited()
                await _TOOLS["Bash"].execute({"command": "pwd"}, ctx)
                assert not await ApplicationService(db).workspace_dirty(version_id)
                await ApplicationService(db)._retire_workspace(version_id)
                await db.rollback()
                await _TOOLS["Bash"].execute({"command": "touch changed.ts"}, ctx)
                assert await ApplicationService(db).workspace_dirty(version_id)
                await _TOOLS["Bash"].execute({"command": "pwd"}, ctx)
                assert digest.await_count == 4
                status = await _TOOLS["application_describe_draft"].execute({}, ctx)
                assert json.loads(status.text)["has_unsaved_changes"]
                result = await _TOOLS["application_save_draft"].execute({}, ctx)
                assert json.loads(result.text)["changed_paths"] == ["changed.ts"]
                await db.commit()
                assert not await ApplicationService(db).workspace_dirty(version_id)
                ctx = cluster.context(db, timed_out)
                await _TOOLS["Bash"].execute({"command": "sleep 100"}, ctx)
                assert await ApplicationService(db).workspace_dirty(
                    timed_out.target.application_version_id
                )
                ctx = cluster.context(db, interrupted)
                with pytest.raises(AgentException, match="暂不可用"):
                    await _TOOLS["Bash"].execute({"command": "echo interrupted"}, ctx)
                assert digest.await_count == 6
                async with workspace.open_workspace(ctx, interrupted.target, write=False) as disk:
                    assert disk.lease.interrupted and disk.lease.dirty
                    cluster.driver.destroy.assert_awaited_once_with(disk.lease.ref)
                    cluster.driver.inventory.assert_awaited_once_with(
                        {"agentos-draft-volume": disk.lease.volume_id}, include_unknown=True
                    )

    asyncio.run(run())


def test_workspace_renewal_failure_does_not_cancel_the_agent_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                draft = await _draft(db)
            async with sessions() as db:
                ctx = cluster.context(db, draft)
                await _TOOLS["Write"].execute({"file_path": "new.ts", "content": "data"}, ctx)
                with monkeypatch.context() as failed:
                    renew = AsyncMock(side_effect=RuntimeError("模拟续租失败"))
                    failed.setattr(WorkspaceService, "renew", renew)
                    failed.setattr(workspace, "_HEARTBEAT_SECONDS", 0)
                    async with asyncio.timeout(5):
                        with pytest.raises(AgentException, match="续租失败") as expired:
                            async with workspace.open_workspace(ctx, draft.target, write=True):
                                await asyncio.Event().wait()
                    assert expired.value.error_code == "application_workspace_expired"
                    renew.assert_awaited_once()
                assert asyncio.current_task().cancelling() == 0
                result = await _TOOLS["Read"].execute({"file_path": "new.ts"}, ctx)
                assert "data" in result.text
                assert await ApplicationService(db).workspace_dirty(
                    draft.target.application_version_id
                )

    asyncio.run(run())


def test_workspace_preserves_original_failure_or_external_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cluster = _Cluster(monkeypatch)

    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as db:
                first = await _draft(db)
                second = await _draft(db)
            async with sessions() as db:
                finish = AsyncMock(side_effect=AgentException.message("租约失效"))
                monkeypatch.setattr(WorkspaceService, "finish", finish)
                with pytest.raises(AgentException, match="文件操作失败"):
                    ctx = cluster.context(db, first)
                    async with workspace.open_workspace(ctx, first.target, write=False):
                        raise AgentException.message("文件操作失败")
                with pytest.raises(asyncio.CancelledError):
                    ctx = cluster.context(db, second)
                    async with workspace.open_workspace(ctx, second.target, write=True):
                        raise asyncio.CancelledError
                assert finish.await_count == 2

    asyncio.run(run())
