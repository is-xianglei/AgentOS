"""命令助手的单次调用期限按驱动配置，与控制面和普通短命令分开。"""

from pathlib import Path
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError

from core.config import Settings
from harness import bootstrap
from harness.adapters.sandbox.cube import driver as cube
from harness.adapters.sandbox.host.driver import HostSandboxDriver
from harness.domain.sandbox import ExecResult, SandboxRef

_NOT_FOUND = ExecResult(0, '{"v":1,"ok":true,"exists":false}', "")


@pytest.mark.parametrize(
    "field", ["cube_helper_timeout_seconds", "sandbox_host_helper_timeout_seconds"],
)
def test_helper_timeout_rejects_nonpositive_seconds(field: str) -> None:
    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None, **{field: 0})
    assert error.value.errors()[0]["loc"] == (field,)


@pytest.mark.anyio
async def test_cube_helper_timeout_applies_to_each_attempt_only(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    env = tmp_path / ".env"
    env.write_text(
        "AGENTOS_SANDBOX_DRIVER=cube\n"
        "AGENTOS_CUBE_API_URL=https://cube.example.test\n"
        "AGENTOS_CUBE_REQUEST_TIMEOUT_SECONDS=31\n"
        "AGENTOS_CUBE_HELPER_TIMEOUT_SECONDS=42\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(bootstrap, "settings", Settings(_env_file=env))
    ref = SandboxRef("cube", "test-sandbox")
    sandbox = Mock(sandbox_id=ref.external_id)
    sandbox.commands.run.side_effect = [TimeoutError(), _NOT_FOUND, ExecResult(0, "ok", "")]
    connect = Mock(return_value=sandbox)
    monkeypatch.setattr(cube.Sandbox, "connect", connect)

    # 绕过进程级缓存，不替换或关闭其他测试的驱动。
    driver = bootstrap.sandbox_driver.__wrapped__()
    try:
        assert await driver.inspect_command(ref, uuid4()) is None
        await driver.exec(ref, ["true"], run_as=None, cwd="/workspace", deadline_seconds=7)
    finally:
        await driver.aclose()

    assert connect.call_args.kwargs["config"].request_timeout == 31
    assert [call.kwargs["timeout"] for call in sandbox.commands.run.call_args_list] == [42, 42, 7]


@pytest.mark.anyio
async def test_host_helper_uses_its_own_timeout(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = Settings(
        _env_file=None,
        sandbox_driver="host",
        sandbox_host_root=str(tmp_path),
        sandbox_host_helper_timeout_seconds=19,
    )
    monkeypatch.setattr(bootstrap, "settings", settings)
    ref = SandboxRef("host", "test-sandbox")
    (tmp_path / ref.external_id).mkdir()
    run = AsyncMock(return_value=_NOT_FOUND)
    monkeypatch.setattr(HostSandboxDriver, "_run", run)

    driver = bootstrap.sandbox_driver.__wrapped__()
    assert await driver.inspect_command(ref, uuid4()) is None
    assert run.await_args.kwargs["deadline_seconds"] == 19
