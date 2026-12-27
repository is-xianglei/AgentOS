"""应用开发卷自检不使用真实集群、对象存储或业务会话。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

from core import config
from harness import bootstrap
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import EgressPolicy, ExecResult, SandboxRef, SandboxSpec, SandboxUser
from scripts import check_application_juicefs as check

_FIRST = SandboxRef("cube", "first")
_SECOND = SandboxRef("cube", "second")


@pytest.fixture
def services(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    settings = SimpleNamespace(
        sandbox_driver="cube",
        minio_endpoint="storage.invalid",
        minio_access_key=None,
        minio_secret_key=None,
        minio_secure=True,
        minio_bucket="test-objects",
    )
    monkeypatch.setattr(config, "settings", settings)
    monkeypatch.setattr("core.object_storage.object_storage_configured", lambda: True)
    client = Mock()
    client.bucket_exists.return_value = True
    monkeypatch.setattr("minio.Minio", Mock(return_value=client))

    spec = SandboxSpec("test", 900, EgressPolicy(False))
    runtime = SimpleNamespace(spec=spec, deployment_tag="test", exec_timeout_seconds=5)
    monkeypatch.setattr(bootstrap, "sandbox_config", lambda: runtime)
    driver = Mock(spec=SandboxDriver)
    driver.create.side_effect = [_FIRST, _SECOND]
    driver.exec.return_value = ExecResult(0, "", "")
    driver.read_file.side_effect = (
        lambda *args, **kwargs: driver.write_files.call_args.args[1][0].data
    )
    monkeypatch.setattr(bootstrap, "sandbox_driver", lambda: driver)
    close = AsyncMock()
    monkeypatch.setattr(bootstrap, "close_sandbox_driver", close)
    cube_settings = Mock()
    monkeypatch.setattr(bootstrap, "_cube_settings", lambda: cube_settings)
    create = Mock(side_effect=lambda name, **kw: SimpleNamespace(volume_id=name, name=name))
    monkeypatch.setattr("cubesandbox.Volume.create", create)
    return SimpleNamespace(driver=driver, client=client, create=create, close=close)


def test_default_check_does_not_write(services: SimpleNamespace) -> None:
    assert check.main([]) == 0
    assert services.client.method_calls == [call.bucket_exists("test-objects")]
    assert services.driver.method_calls == [call.inventory({"agentos-deployment": "test"})]
    services.create.assert_not_called()
    services.close.assert_awaited_once()


@pytest.mark.parametrize("option", ["--smoke", "--smoke-test=private-input"])
def test_invalid_option_cannot_trigger_writes(
    services: SimpleNamespace, option: str, capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as error:
        check.main([option])
    assert error.value.code == 2
    assert "private-input" not in capsys.readouterr().err
    services.create.assert_not_called()
    assert not services.driver.mock_calls


def test_missing_business_bucket_does_not_create_it(services: SimpleNamespace) -> None:
    services.client.bucket_exists.return_value = False
    assert check.main([]) == 1
    services.client.make_bucket.assert_not_called()
    services.driver.inventory.assert_awaited_once()


def test_unsupported_host_never_opens_a_sandbox(services: SimpleNamespace) -> None:
    config.settings.sandbox_driver = "host"
    assert check.main(["--smoke-test"]) == 1
    services.create.assert_not_called()
    assert not services.driver.mock_calls


def test_bucket_error_does_not_print_connection_details(
    services: SimpleNamespace, capsys: pytest.CaptureFixture[str],
) -> None:
    services.client.bucket_exists.side_effect = RuntimeError("private-error-body")
    assert check.main([]) == 1
    services.driver.inventory.assert_awaited_once()
    output = capsys.readouterr()
    assert "private-error-body" not in output.err + output.out


def test_remounts_the_same_volume_after_destroying_the_writer(services: SimpleNamespace) -> None:
    assert check.main(["--smoke-test"]) == 0
    driver = services.driver
    services.create.assert_called_once()
    volume_id = services.create.call_args.args[0]
    assert volume_id.startswith("agentos-check-")
    assert services.create.call_args.kwargs["driver"] == "juicefs"
    first, second = driver.create.await_args_list
    assert first == second
    assert first.args[0].volume_id == volume_id
    assert first.args[0].label_map() == {"agentos-juicefs-check": volume_id}
    assert [operation[0] for operation in driver.method_calls] == [
        "inventory", "create", "exec", "write_files", "destroy",
        "ensure_volume", "create", "exec", "read_file", "destroy", "destroy_volume",
    ]
    first_probe, second_probe = driver.exec.await_args_list
    assert first_probe.args[1][-2:] == ["/mnt/agentos", "prepare"]
    assert second_probe.args[1][-2:] == ["/mnt/agentos", "check"]
    driver.ensure_volume.assert_awaited_once_with(volume_id, create=False)
    writer, files = driver.write_files.await_args.args
    assert writer == _FIRST
    assert files[0].path.startswith("/mnt/agentos/")
    assert driver.write_files.await_args.kwargs["run_as"] == SandboxUser.AGENT
    driver.read_file.assert_awaited_once_with(
        _SECOND, files[0].path, run_as=SandboxUser.AGENT, max_bytes=len(files[0].data),
    )
    assert driver.destroy.await_args_list == [call(_FIRST), call(_SECOND)]
    driver.destroy_volume.assert_awaited_once_with(volume_id)


def test_missing_mount_stops_before_probe_file_write(
    services: SimpleNamespace, capsys: pytest.CaptureFixture[str],
) -> None:
    driver = services.driver
    driver.exec.return_value = ExecResult(1, "", "private-error-body")
    assert check.main(["--smoke-test"]) == 1
    driver.write_files.assert_not_awaited()
    driver.destroy.assert_awaited_once_with(_FIRST)
    driver.destroy_volume.assert_awaited_once_with(services.create.call_args.args[0])
    output = capsys.readouterr()
    assert "private-error-body" not in output.err + output.out


@pytest.mark.parametrize("operation", ["inventory", "provision", "mismatch"])
def test_unknown_ownership_never_triggers_cleanup(
    services: SimpleNamespace, operation: str, capsys: pytest.CaptureFixture[str],
) -> None:
    error = RuntimeError("private-error-body")
    if operation == "inventory":
        services.driver.inventory.side_effect = error
    elif operation == "provision":
        services.create.side_effect = error
    else:
        services.create.side_effect = None
        services.create.return_value = SimpleNamespace(volume_id="another", name="another")
    assert check.main(["--smoke-test"]) == 1
    services.driver.create.assert_not_awaited()
    services.driver.destroy_volume.assert_not_awaited()
    services.close.assert_awaited_once()
    output = capsys.readouterr()
    assert "private-error-body" not in output.err + output.out


@pytest.mark.parametrize("operation", ["write", "read", "destroy", "cleanup"])
def test_smoke_failures_clean_up_only_the_provisioned_volume(
    services: SimpleNamespace, operation: str, capsys: pytest.CaptureFixture[str],
) -> None:
    driver = services.driver
    if operation == "write":
        driver.write_files.side_effect = RuntimeError("private-error-body")
    elif operation == "read":
        driver.read_file.side_effect = None
        driver.read_file.return_value = b"different content"
    elif operation == "destroy":
        driver.destroy.side_effect = RuntimeError("private-error-body")
    else:
        driver.destroy_volume.side_effect = RuntimeError("private-error-body")
    assert check.main(["--smoke-test"]) == 1
    expected = [call(_FIRST)]
    if operation in ("read", "cleanup"):
        expected.append(call(_SECOND))
    assert driver.destroy.await_args_list == expected
    driver.destroy_volume.assert_awaited_once_with(services.create.call_args.args[0])
    output = capsys.readouterr()
    assert "private-error-body" not in output.err + output.out
    assert "校验通过" not in output.out
