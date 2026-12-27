"""历史工程在当前 Cube 镜像上构建，保留认领时的源码和 SDK。"""

import asyncio
import hashlib
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest

from application import actions, worker
from application.build_types import BuildClaim
from application.repository import ApplicationRepository
from application.worker import ApplicationBuildWorker
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandProgress,
    CommandState,
    EgressPolicy,
    ExecResult,
    OutputCursor,
    SandboxRef,
    SandboxSpec,
    SandboxUser,
)

REF = SandboxRef("cube", "build")
PROTECTED = {"deno.json": b"{}", "src/main.tsx": b"legacy"}
SOURCE = actions._archive({**PROTECTED, "package.json": b"{}", "src/App.tsx": b"edited"})
PREVIEW = actions._archive({"index.html": b"<main>preview</main>"})


@pytest.fixture
def claim() -> BuildClaim:
    toolchain = {
        "template_ref": "retired",
        "image_digest": "cube:retired",
        "runtime_sdk_version": "1.0.1",
        "sdk_sha256": hashlib.sha256(actions.sdk_archive("1.0.1")).hexdigest(),
        "protected_files": list(PROTECTED),
    }
    return BuildClaim(
        application_id=uuid4(),
        workspace_id=uuid4(),
        build_id=uuid4(),
        application_version_id=uuid4(),
        edit_sequence=2,
        template_release_id=uuid4(),
        source_artifact_id=uuid4(),
        token=uuid4(),
        toolchain=toolchain,
    )


@pytest.fixture
def driver() -> Mock:
    fake = Mock(spec=SandboxDriver)
    fake.name = "cube"
    fake.capabilities = SimpleNamespace(isolated=True, user_switch=True)
    fake.create.return_value = REF
    fake.exec.return_value = ExecResult(0, "", "")
    running = CommandProgress(uuid4(), CommandState.RUNNING, None, "", "", OutputCursor())
    done = replace(running, state=CommandState.EXITED, exit_code=0)
    fake.start_command.return_value = running
    # 只有 Vite 探活时命令仍需运行，安装、检查、构建、打包均一次完成。
    fake.poll_command.side_effect = [done, running, done, done, done]
    fake.read_file.return_value = PREVIEW
    return fake


@pytest.fixture(autouse=True)
def source(claim: BuildClaim, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    original = actions._archive({**PROTECTED, "package.json": b"{}"})
    baseline = SimpleNamespace(id=uuid4(), data=original)
    draft = SimpleNamespace(id=claim.source_artifact_id, data=SOURCE)
    template = SimpleNamespace(source_artifact_id=baseline.id, protected_files=list(PROTECTED))
    artifacts = {draft.id: draft, baseline.id: baseline}
    get_artifact = AsyncMock(side_effect=lambda key, *, kind: artifacts[key])
    monkeypatch.setattr(ApplicationRepository, "get_template", AsyncMock(return_value=template))
    monkeypatch.setattr(ApplicationRepository, "get_artifact", get_artifact)
    monkeypatch.setattr(actions, "read_source", AsyncMock(side_effect=lambda item: item.data))
    return draft


@pytest.fixture
def builder(driver: Mock, monkeypatch: pytest.MonkeyPatch) -> ApplicationBuildWorker:
    config = SandboxConfig(
        spec=SandboxSpec("current", 900, EgressPolicy(False)),
        deployment_tag="test",
        create_deadline_seconds=60,
        max_per_workspace=3,
        max_running_commands=10,
        bash_yield_seconds=1,
        default_timeout_seconds=30,
        max_timeout_seconds=300,
        output_limit_chars=4096,
        file_max_bytes=1024 * 1024,
        exec_timeout_seconds=5,
    )
    sessions = MagicMock()
    sessions.return_value.__aenter__.return_value = AsyncMock()
    monkeypatch.setattr(worker, "AsyncSessionLocal", sessions)
    builder = ApplicationBuildWorker(driver=driver, config=config)
    builder._append_log = AsyncMock()
    builder._update_phase = AsyncMock()
    builder._complete = AsyncMock(return_value=True)
    builder._fail = AsyncMock(return_value=True)
    return builder


@pytest.mark.parametrize("legacy", [True, False])
@pytest.mark.parametrize(
    ("egress", "install"),
    [
        (EgressPolicy(False), "deno install --cached-only --frozen"),
        (EgressPolicy(True), "deno install --frozen"),
        (EgressPolicy(False, allow_out=("registry.npmjs.org",)), "deno install --frozen"),
    ],
)
def test_build_uses_current_image_and_original_project(
    builder: ApplicationBuildWorker,
    driver: Mock,
    claim: BuildClaim,
    monkeypatch: pytest.MonkeyPatch,
    egress: EgressPolicy,
    install: str,
    legacy: bool,
) -> None:
    if not legacy:
        del claim.toolchain["template_ref"]
        del claim.toolchain["image_digest"]
    spec = replace(builder.config.spec, egress=egress)
    builder.config = replace(builder.config, spec=spec)
    acquire = AsyncMock(return_value=claim)
    monkeypatch.setattr(ApplicationRepository, "claim_build", acquire)
    asyncio.run(builder._handle_build({"build_id": str(claim.build_id)}))

    assert acquire.await_args.kwargs["runtime_template_ref"] == "current"
    created = driver.create.await_args.args[0]
    assert created.template_ref == "current" and created.volume_id is None
    assert created.egress == egress
    assert driver.write_files.await_args.kwargs["run_as"] is None
    files = {file.path: file.data for file in driver.write_files.await_args.args[1]}
    assert files["/opt/agentos/source.zip"] == SOURCE
    assert files["/opt/agentos/protected-files.txt"] == b"deno.json\nsrc/main.tsx\n"
    assert files["/opt/agentos/runtime-sdk.zip"] == actions.sdk_archive("1.0.1")
    # 1.0.1 归档内的 SDK 声明和旧工程的导入目录均为 1.1.0。
    assert driver.exec.await_args_list[0].args[1][-1] == "1.1.0"
    commands = [call.args[1] for call in driver.start_command.await_args_list]
    assert commands[0].script == install
    assert all(command.run_as == SandboxUser.AGENT for command in commands)
    builder._fail.assert_not_awaited()
    builder._complete.assert_awaited_once()
    assert builder._complete.await_args.args[-1] == PREVIEW
    driver.destroy.assert_awaited_once_with(REF)


def test_incomplete_source_fails_before_creation(
    builder: ApplicationBuildWorker, driver: Mock, claim: BuildClaim, source: SimpleNamespace,
) -> None:
    source.data = actions._archive({"package.json": b"{}", "src/App.tsx": b"edited"})
    asyncio.run(builder._execute(claim))
    assert builder._fail.await_args.args[1] == "build_failed"
    driver.create.assert_not_awaited()
    builder._complete.assert_not_awaited()


def test_sdk_mismatch_fails_before_creation(
    builder: ApplicationBuildWorker, driver: Mock, claim: BuildClaim,
) -> None:
    claim.toolchain["sdk_sha256"] = "0" * 64
    asyncio.run(builder._execute(claim))
    assert builder._fail.await_args.args[1] == "runtime_assets_invalid"
    driver.create.assert_not_awaited()
    builder._complete.assert_not_awaited()


def test_failed_initialization_releases_sandbox(
    builder: ApplicationBuildWorker, driver: Mock, claim: BuildClaim,
) -> None:
    driver.exec.return_value = ExecResult(1, "", "prepare failed")
    asyncio.run(builder._execute(claim))
    assert builder._fail.await_args.args[1] == "initialization_failed"
    driver.start_command.assert_not_awaited()
    builder._complete.assert_not_awaited()
    driver.destroy.assert_awaited_once_with(REF)
