"""host 驱动端到端：在本机临时目录里真实运行命令助手（docs/sandbox-design.md 6.4 节）。

不连数据库，也不经编排层；覆盖驱动契约里与命令、文件、清单、销毁相关的部分。
"""

import asyncio
import time
from pathlib import Path
from uuid import uuid4

import pytest

from harness.adapters.sandbox.host.driver import HostSandboxDriver
from harness.domain.sandbox import (
    CommandNotFound,
    CommandSpec,
    CommandState,
    EgressPolicy,
    FileWrite,
    OutputCursor,
    SandboxFileNotFound,
    SandboxFileTooLarge,
    SandboxGone,
    SandboxSpec,
    SandboxUnsupported,
    SandboxUser,
)

pytestmark = pytest.mark.anyio

_SPEC = SandboxSpec(
    template_ref="host",
    idle_pause_seconds=900,
    egress=EgressPolicy(allow_internet=False),
    labels=(("agentos-deployment", "test"), ("agentos-session", "7")),
)


def _command(script: str, workspace: str, *, timeout: int = 30) -> CommandSpec:
    return CommandSpec(
        command_id=uuid4(),
        script=script,
        cwd=workspace,
        run_as=SandboxUser.AGENT,
        timeout_seconds=timeout,
    )


async def _until_terminal(driver: HostSandboxDriver, ref, command_id, seconds: float = 10.0):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        status = await driver.inspect_command(ref, command_id)
        if status is not None and status.state.terminal:
            return status
        await asyncio.sleep(0.05)
    raise AssertionError("命令没有在期限内结束")


async def test_command_runs_detached_and_output_is_polled(tmp_path: Path) -> None:
    driver = HostSandboxDriver(tmp_path, log_max_bytes=1024 * 1024)
    ref = await driver.create(_SPEC)
    workspace = driver.layout(ref).workspace
    spec = _command("echo 你好; echo 错误 >&2; exit 3", workspace)

    started = await driver.start_command(ref, spec)
    again = await driver.start_command(ref, spec)
    status = await _until_terminal(driver, ref, spec.command_id)
    progress = await driver.poll_command(
        ref, spec.command_id, OutputCursor(), max_bytes=1024, tail=True
    )

    assert started.command_id == again.command_id == spec.command_id
    assert (status.state, status.exit_code) == (CommandState.EXITED, 3)
    assert (progress.stdout, progress.stderr) == ("你好\n", "错误\n")
    assert progress.cursor == OutputCursor(len("你好\n".encode()), len("错误\n".encode()))


async def test_stop_kills_running_command_and_unknown_id_is_not_found(tmp_path: Path) -> None:
    driver = HostSandboxDriver(tmp_path, log_max_bytes=1024 * 1024)
    ref = await driver.create(_SPEC)
    spec = _command("sleep 30", driver.layout(ref).workspace)
    await driver.start_command(ref, spec)

    stopped = await driver.stop_command(ref, spec.command_id, reason="requested")

    assert (stopped.state, stopped.stop_reason) == (CommandState.KILLED, "requested")
    assert await driver.inspect_command(ref, uuid4()) is None
    with pytest.raises(CommandNotFound):
        await driver.poll_command(ref, uuid4(), OutputCursor(), max_bytes=10, tail=False)


async def test_timeout_is_enforced_by_the_helper(tmp_path: Path) -> None:
    driver = HostSandboxDriver(tmp_path, log_max_bytes=1024 * 1024)
    ref = await driver.create(_SPEC)
    spec = _command("sleep 30", driver.layout(ref).workspace, timeout=1)
    await driver.start_command(ref, spec)

    status = await _until_terminal(driver, ref, spec.command_id, seconds=15)

    assert (status.state, status.stop_reason) == (CommandState.TIMED_OUT, "timeout")


async def test_files_exec_inventory_and_destroy(tmp_path: Path) -> None:
    driver = HostSandboxDriver(tmp_path, log_max_bytes=1024 * 1024)
    ref = await driver.create(_SPEC)
    workspace = driver.layout(ref).workspace
    target = f"{workspace}/sub/a.txt"

    await driver.write_files(ref, [FileWrite(target, "内容".encode())], run_as=SandboxUser.AGENT)
    data = await driver.read_file(ref, target, run_as=SandboxUser.AGENT, max_bytes=100)
    listed = await driver.exec(
        ref, ["ls", "sub"], run_as=SandboxUser.AGENT, cwd=workspace, deadline_seconds=10
    )
    inventory = await driver.inventory({"agentos-deployment": "test"})
    other = await driver.inventory({"agentos-deployment": "other"})

    assert data == "内容".encode()
    assert (listed.exit_code, listed.stdout) == (0, "a.txt\n")
    assert [item.external_id for item in inventory] == [ref.external_id]
    assert inventory[0].label("agentos-session") == "7"
    assert other == []
    with pytest.raises(SandboxFileTooLarge):
        await driver.read_file(ref, target, run_as=SandboxUser.AGENT, max_bytes=2)
    with pytest.raises(SandboxFileNotFound):
        await driver.read_file(ref, f"{workspace}/none", run_as=SandboxUser.AGENT, max_bytes=2)

    await driver.destroy(ref)
    await driver.destroy(ref)

    with pytest.raises(SandboxGone):
        await driver.resume(ref)


async def test_host_driver_declares_no_isolation_and_rejects_snapshots(tmp_path: Path) -> None:
    driver = HostSandboxDriver(tmp_path, log_max_bytes=1024 * 1024)

    assert driver.capabilities.isolated is False
    assert driver.capabilities.user_switch is False
    with pytest.raises(SandboxUnsupported):
        await driver.create(_SPEC, from_snapshot="snap-1")
