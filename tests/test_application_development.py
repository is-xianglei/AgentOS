"""应用开发沙箱的身份、恢复、命令编排与预览失败约束。"""

from unittest.mock import AsyncMock, Mock
from uuid import uuid4, uuid7

import pytest

from application import actions
from application.build_diagnostics import parse_build_diagnostics
from application.development import DevelopmentError, prepare_development
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandProgress,
    CommandSpec,
    CommandState,
    DriverCapabilities,
    EgressPolicy,
    ExecResult,
    FileWrite,
    OutputCursor,
    SandboxGone,
    SandboxRef,
    SandboxSpec,
    SandboxUnavailable,
    SandboxUser,
)

pytestmark = pytest.mark.anyio
VERSION_ID = uuid4()
SDK_HASH = actions.hashlib.sha256(actions.sdk_archive("1.0.0")).hexdigest()
APPLICATION_ID = uuid7()
WORKSPACE_ID = uuid7()
CONFIG = SandboxConfig(
    spec=SandboxSpec("frontend", 900, EgressPolicy(False)),
    deployment_tag="test",
    create_deadline_seconds=120,
    max_per_workspace=2,
    max_running_commands=8,
    bash_yield_seconds=60,
    default_timeout_seconds=600,
    max_timeout_seconds=7200,
    output_limit_chars=30000,
    file_max_bytes=100 * 1024 * 1024,
    exec_timeout_seconds=60,
)


@pytest.fixture
def driver() -> Mock:
    sandbox = Mock(spec=SandboxDriver)
    sandbox.name = "cube"
    sandbox.capabilities = DriverCapabilities(True, True, True, True, True, True)
    sandbox.create.return_value = SandboxRef("cube", "new")
    sandbox.exec.return_value = ExecResult(0, "", "")
    sandbox.read_file.return_value = b"preview"
    sandbox.inspect_command.return_value = CommandProgress(
        uuid4(), CommandState.RUNNING, None, "", "", OutputCursor()
    )

    specs: dict[object, CommandSpec] = {}

    def start(ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        specs[spec.command_id] = spec
        if spec.script == "deno task dev":
            return sandbox.inspect_command.return_value
        return CommandProgress(spec.command_id, CommandState.EXITED, 0, "", "", OutputCursor())

    def poll(
        ref: SandboxRef,
        command_id,
        cursor: OutputCursor,
        *,
        max_bytes: int,
        tail: bool,
    ) -> CommandProgress:
        spec = specs.get(command_id)
        if spec is None or spec.script == "deno task dev":
            return CommandProgress(command_id, CommandState.RUNNING, None, "", "", cursor)
        return CommandProgress(command_id, CommandState.EXITED, 0, "", "", cursor)

    sandbox.start_command.side_effect = start
    sandbox.poll_command.side_effect = poll
    return sandbox


async def test_initialize_application_with_isolated_preview(driver: Mock) -> None:
    progress = AsyncMock()
    token = uuid4()
    preview = await prepare_development(
        driver,
        CONFIG,
        application_id=APPLICATION_ID,
        version_id=VERSION_ID,
        sdk_hash=SDK_HASH,
        sdk_version="1.0.0",
        workspace_id=WORKSPACE_ID,
        token=token,
        ref=None,
        command_id=None,
        source=None,
        progress=progress,
    )
    assert preview == b"preview"
    assert driver.create.await_args.args[0].label_map() == {
        "agentos-application-deployment": "test",
        "agentos-application": str(APPLICATION_ID),
        "agentos-application-version": str(VERSION_ID),
        "agentos-workspace": str(WORKSPACE_ID),
        "agentos-creation-token": str(token),
    }
    driver.write_files.assert_awaited_once()
    prepare, probe, cleanup = driver.exec.await_args_list
    assert prepare.kwargs["run_as"] is None
    assert prepare.args[1] == [
        "python3",
        "-I",
        "/workspace/application.py",
        "prepare",
        str(APPLICATION_ID),
        str(VERSION_ID),
        "1.0.0",
    ]
    assert probe.kwargs["run_as"] == cleanup.kwargs["run_as"] == SandboxUser.AGENT
    assert "5173" in probe.args[1][-1]
    specs = [call.args[1] for call in driver.start_command.await_args_list]
    assert all(spec.command_id.version == 7 for spec in specs)
    assert all(spec.run_as == SandboxUser.AGENT for spec in specs)
    assert all(spec.cwd == "/workspace/application" for spec in specs)
    assert [spec.script for spec in specs] == [
        "deno install --cached-only --frozen",
        "deno task dev",
        "deno task check",
        "deno task build",
        "python3 -I /workspace/application.py pack",
    ]
    assert [call.args[0] for call in progress.await_args_list] == [
        "creating_sandbox",
        "initializing",
        "installing_dependencies",
        "starting_dev_server",
        "checking",
        "building_frontend",
        "packaging",
    ]
    assert progress.await_args.args[2] == specs[1].command_id


async def test_resume_reuses_server_and_retains_workspace(driver: Mock) -> None:
    existing = SandboxRef("cube", "existing")
    driver.resume.return_value = existing
    command = uuid7()
    progress = AsyncMock()
    await prepare_development(
        driver,
        CONFIG,
        application_id=APPLICATION_ID,
        version_id=VERSION_ID,
        sdk_hash=SDK_HASH,
        sdk_version="1.0.0",
        workspace_id=WORKSPACE_ID,
        token=uuid4(),
        ref=existing,
        command_id=command,
        source=b"old revision",
        progress=progress,
    )
    driver.create.assert_not_awaited()
    driver.write_files.assert_not_awaited()
    scripts = [call.args[1].script for call in driver.start_command.await_args_list]
    assert "deno task dev" not in scripts
    assert progress.await_args.args[2] == command


async def test_lost_sandbox_restores_source(driver: Mock) -> None:
    driver.resume.side_effect = SandboxGone("已销毁")
    await prepare_development(
        driver,
        CONFIG,
        application_id=APPLICATION_ID,
        version_id=VERSION_ID,
        sdk_hash=SDK_HASH,
        sdk_version="1.0.0",
        workspace_id=WORKSPACE_ID,
        token=uuid4(),
        ref=SandboxRef("cube", "lost"),
        command_id=uuid7(),
        source=b"source",
        progress=AsyncMock(),
    )
    upload = driver.write_files.await_args
    expected_files = [FileWrite("/workspace/source.zip", b"source")]
    assert upload.args[0] == driver.create.return_value
    assert upload.args[1][-1:] == expected_files
    assert upload.kwargs["run_as"] is None
    assert driver.start_command.await_args_list[0].args[1].script == "deno install --frozen"


async def test_transient_error_does_not_replace_sandbox(driver: Mock) -> None:
    driver.resume.side_effect = SandboxUnavailable("暂时无法连接")
    with pytest.raises(SandboxUnavailable):
        await prepare_development(
            driver,
            CONFIG,
            application_id=APPLICATION_ID,
            version_id=VERSION_ID,
            sdk_hash=SDK_HASH,
            sdk_version="1.0.0",
            workspace_id=WORKSPACE_ID,
            token=uuid4(),
            ref=SandboxRef("cube", "existing"),
            command_id=uuid7(),
            source=None,
            progress=AsyncMock(),
        )
    driver.create.assert_not_awaited()


async def test_creation_lost_lease_releases_sandbox(driver: Mock) -> None:
    progress = AsyncMock(side_effect=[None, RuntimeError("租约失效")])
    with pytest.raises(RuntimeError, match="租约失效"):
        await prepare_development(
            driver,
            CONFIG,
            application_id=APPLICATION_ID,
            version_id=VERSION_ID,
            sdk_hash=SDK_HASH,
            sdk_version="1.0.0",
            workspace_id=WORKSPACE_ID,
            token=uuid4(),
            ref=None,
            command_id=None,
            source=None,
            progress=progress,
        )
    driver.destroy.assert_awaited_once_with(driver.create.return_value)
    driver.exec.assert_not_awaited()


@pytest.mark.parametrize(
    ("step", "code"),
    [
        ("deno task check", "check_failed"),
        ("deno task build", "build_failed"),
        ("deno task dev", "dev_server_failed"),
    ],
)
async def test_command_error_never_returns_preview(driver: Mock, step: str, code: str) -> None:
    original = driver.poll_command.side_effect
    command_specs: dict[object, CommandSpec] = {}
    original_start = driver.start_command.side_effect

    def track_start(ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        command_specs[spec.command_id] = spec
        return original_start(ref, spec)

    def fail(
        ref: SandboxRef,
        command_id,
        cursor: OutputCursor,
        *,
        max_bytes: int,
        tail: bool,
    ) -> CommandProgress:
        if command_specs[command_id].script == step:
            return CommandProgress(
                command_id, CommandState.EXITED, 1, "", "内部详情", OutputCursor(0, 4)
            )
        return original(ref, command_id, cursor, max_bytes=max_bytes, tail=tail)

    driver.start_command.side_effect = track_start
    driver.poll_command.side_effect = fail
    with pytest.raises(DevelopmentError) as exc:
        await prepare_development(
            driver,
            CONFIG,
            application_id=APPLICATION_ID,
            version_id=VERSION_ID,
            sdk_hash=SDK_HASH,
            sdk_version="1.0.0",
            workspace_id=WORKSPACE_ID,
            token=uuid4(),
            ref=None,
            command_id=None,
            source=None,
            progress=AsyncMock(),
        )
    assert exc.value.code == code
    assert exc.value.stderr == "内部详情"
    assert "内部详情" not in str(exc.value)
    driver.read_file.assert_not_awaited()


async def test_terminal_build_uses_tail_for_unread_diagnostics(driver: Mock) -> None:
    original_poll = driver.poll_command.side_effect
    first_cursor = OutputCursor(stderr=65536)
    diagnostic = "TS2322: Type 'string' is not assignable to type 'number'."
    error_output = f"{diagnostic}\n    at file:///workspace/application/src/App.tsx:2:7\n"
    terminal_attempts: list[bool] = []
    log_output = AsyncMock()

    def poll(
        ref: SandboxRef,
        command_id,
        cursor: OutputCursor,
        *,
        max_bytes: int,
        tail: bool,
    ) -> CommandProgress:
        spec = driver.start_command.await_args.args[1]
        if spec.script != "deno task check":
            return original_poll(ref, command_id, cursor, max_bytes=max_bytes, tail=tail)
        terminal_attempts.append(tail)
        if not tail:
            return CommandProgress(
                command_id,
                CommandState.EXITED,
                1,
                "",
                "x" * first_cursor.stderr,
                first_cursor,
                remaining_bytes=3 * max_bytes,
            )
        assert cursor == first_cursor
        return CommandProgress(
            command_id,
            CommandState.EXITED,
            1,
            "",
            error_output,
            OutputCursor(stderr=4 * max_bytes),
            omitted_bytes=3 * max_bytes - len(error_output),
        )

    driver.poll_command.side_effect = poll
    with pytest.raises(DevelopmentError) as exc:
        await prepare_development(
            driver,
            CONFIG,
            application_id=APPLICATION_ID,
            version_id=VERSION_ID,
            sdk_hash=SDK_HASH,
            sdk_version="1.0.0",
            workspace_id=WORKSPACE_ID,
            token=uuid4(),
            ref=None,
            command_id=None,
            source=None,
            progress=AsyncMock(),
            log_output=log_output,
        )
    assert terminal_attempts == [False, True]
    assert exc.value.phase == "checking"
    assert exc.value.stderr.endswith(error_output)
    assert len(exc.value.stderr) <= 32000
    assert log_output.await_args.args[2].omitted_bytes > 0
    parsed = parse_build_diagnostics(exc.value.phase, exc.value.code, "", exc.value.stderr)
    assert parsed[0].code == "TS2322"
    assert parsed[0].path == "src/App.tsx"


async def test_log_output_receives_incremental_stdout_and_stderr(driver: Mock) -> None:
    specs: dict[object, CommandSpec] = {}
    install_cursors: list[OutputCursor] = []
    original_start = driver.start_command.side_effect
    original_poll = driver.poll_command.side_effect

    def track_start(ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        specs[spec.command_id] = spec
        return original_start(ref, spec)

    def output(
        ref: SandboxRef,
        command_id,
        cursor: OutputCursor,
        *,
        max_bytes: int,
        tail: bool,
    ) -> CommandProgress:
        spec = specs[command_id]
        if spec.script == "deno install --cached-only --frozen":
            install_cursors.append(cursor)
            if cursor == OutputCursor():
                return CommandProgress(
                    command_id,
                    CommandState.RUNNING,
                    None,
                    "install stdout",
                    "install stderr",
                    OutputCursor(14, 14),
                )
            return CommandProgress(
                command_id,
                CommandState.EXITED,
                0,
                " more stdout",
                " more stderr",
                OutputCursor(26, 26),
            )
        if spec.script == "deno task dev":
            return CommandProgress(
                command_id,
                CommandState.RUNNING,
                None,
                "vite stdout",
                "vite stderr",
                OutputCursor(12, 11),
            )
        return original_poll(ref, command_id, cursor, max_bytes=max_bytes, tail=tail)

    driver.start_command.side_effect = track_start
    driver.poll_command.side_effect = output
    log_output = AsyncMock()

    await prepare_development(
        driver,
        CONFIG,
        application_id=APPLICATION_ID,
        version_id=VERSION_ID,
        sdk_hash=SDK_HASH,
        sdk_version="1.0.0",
        workspace_id=WORKSPACE_ID,
        token=uuid4(),
        ref=None,
        command_id=None,
        source=None,
        progress=AsyncMock(),
        log_output=log_output,
    )

    emitted = [call.args for call in log_output.await_args_list]
    assert any(
        phase == "installing_dependencies"
        and progress.stdout == " more stdout"
        and progress.stderr == " more stderr"
        for phase, _, progress in emitted
    )
    assert install_cursors == [OutputCursor(), OutputCursor(14, 14)]
    assert any(
        phase == "starting_dev_server"
        and progress.stdout == "vite stdout"
        and progress.stderr == "vite stderr"
        for phase, _, progress in emitted
    )
