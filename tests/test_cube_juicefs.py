"""通过本地 Cube SDK 组装请求，只替换 HTTP 传输，不访问集群。"""

import asyncio
import json
import traceback
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
import requests

from harness.adapters.sandbox.cube.driver import CubeSandboxDriver, CubeSettings
from harness.adapters.sandbox.host.driver import HostSandboxDriver
from harness.domain.sandbox import (
    EgressPolicy,
    SandboxGone,
    SandboxMisconfigured,
    SandboxRef,
    SandboxSpec,
    SandboxUnavailable,
    SandboxUnsupported,
)

_API = "https://cube.invalid"
_VOLUME_ID = "agentos-test-volume"
_INFO = {"volumeID": _VOLUME_ID, "name": _VOLUME_ID}
_SPEC = SandboxSpec("test-template", 900, EgressPolicy(False))
_REF = SandboxRef("cube", "draft-1")
_LABELS = {"agentos-draft-volume": _VOLUME_ID}
_EXITED = "sandbox draft-1 is not connectable in state 'stopped'"


def _response(
    status: int, data: dict[str, Any] | list[dict[str, Any]]
) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(data).encode()
    return response


@pytest.fixture
def request_mock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    request = Mock()
    monkeypatch.setattr(requests.Session, "request", request)
    return request


@pytest.fixture
def driver(request_mock: Mock) -> Iterator[CubeSandboxDriver]:
    settings = CubeSettings(
        api_url=_API,
        api_key=None,
        proxy_node_ip=None,
        proxy_port=80,
        sandbox_domain="cube.invalid",
        request_timeout_seconds=3,
        helper_timeout_seconds=3,
        io_threads=1,
        log_max_bytes=1024,
    )
    instance = CubeSandboxDriver(settings, idle_pause_seconds=900)
    try:
        yield instance
    finally:
        asyncio.run(instance.aclose())


def test_provision_and_mount_named_juicefs_volume(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    sandbox = {"sandboxID": "first", "templateID": "test-template"}
    request_mock.side_effect = [_response(201, _INFO), _response(201, sandbox)]
    spec = replace(_SPEC, volume_id=_VOLUME_ID).labelled({"owner": "session"})

    asyncio.run(driver.ensure_volume(_VOLUME_ID, create=True))
    ref = asyncio.run(driver.create(spec))

    assert ref.external_id == "first"
    provision, create = request_mock.call_args_list
    assert provision.args == ("POST", f"{_API}/volumes")
    assert provision.kwargs["json"] == {"name": _VOLUME_ID, "driver": "juicefs"}
    assert create.args == ("POST", f"{_API}/sandboxes")
    payload = create.kwargs["json"]
    assert payload["volumeMounts"] == [{"name": _VOLUME_ID, "path": "/mnt/agentos"}]
    assert payload["metadata"] == {"owner": "session"}
    assert payload["lifecycle"] == {"onTimeout": "pause", "autoResume": True}


def test_ordinary_sandbox_does_not_request_a_volume(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.return_value = _response(201, {"sandboxID": "ordinary"})
    asyncio.run(driver.create(_SPEC))
    assert request_mock.call_count == 1
    assert "volumeMounts" not in request_mock.call_args.kwargs["json"]


def test_workspace_bypasses_cached_handle_and_checks_each_lease(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    sandbox = {"sandboxID": _REF.external_id, "templateID": "test-template"}
    request_mock.side_effect = [
        _response(201, sandbox),
        _response(200, sandbox),
        _response(404, {"message": "sandbox draft-1 not found"}),
    ]
    ref = asyncio.run(driver.create(replace(_SPEC, volume_id=_VOLUME_ID)))
    assert asyncio.run(driver.resume_workspace(ref)) == ref
    with pytest.raises(SandboxGone):
        asyncio.run(driver.resume_workspace(ref))
    assert [call.args for call in request_mock.call_args_list] == [
        ("POST", f"{_API}/sandboxes"),
        ("POST", f"{_API}/sandboxes/draft-1/connect"),
        ("POST", f"{_API}/sandboxes/draft-1/connect"),
    ]
    assert request_mock.call_args.kwargs["json"] == {"timeout": 900}


@pytest.mark.parametrize("state", ["stopped", "error"])
def test_exited_workspace_is_destroyed_before_replacement(
    driver: CubeSandboxDriver, request_mock: Mock, state: str,
) -> None:
    message = f"sandbox draft-1 is not connectable in state '{state}'"
    request_mock.side_effect = [_response(409, {"message": message}), _response(204, {})]
    with pytest.raises(SandboxGone):
        asyncio.run(driver.resume_workspace(_REF))
    assert [call.args for call in request_mock.call_args_list] == [
        ("POST", f"{_API}/sandboxes/draft-1/connect"),
        ("DELETE", f"{_API}/sandboxes/draft-1"),
    ]


@pytest.mark.parametrize("status", [410, 503])
def test_exited_workspace_delete_failure_blocks_replacement(
    driver: CubeSandboxDriver, request_mock: Mock, status: int,
) -> None:
    failure = _response(status, {"message": "private-response"})
    request_mock.side_effect = [_response(409, {"message": _EXITED}), failure]
    with pytest.raises(SandboxUnavailable) as error:
        asyncio.run(driver.resume_workspace(_REF))
    assert request_mock.call_args.args == ("DELETE", f"{_API}/sandboxes/draft-1")
    assert "private-response" not in "".join(traceback.format_exception(error.value))


def test_workspace_timeout_keeps_the_instance(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.side_effect = requests.Timeout("private-response")
    with pytest.raises(SandboxUnavailable) as error:
        asyncio.run(driver.resume_workspace(_REF))
    assert request_mock.call_count == 1
    assert "private-response" not in "".join(traceback.format_exception(error.value))


@pytest.mark.parametrize(
    ("status", "message"),
    (
        (409, "concurrent lifecycle transition"),
        (409, "sandbox draft-2 is not connectable in state 'stopped'"),
        (409, "sandbox draft-1 is not connectable in state 'unknown'"),
        (500, _EXITED),
    ),
)
def test_ambiguous_workspace_connect_failure_never_kills_a_sandbox(
    driver: CubeSandboxDriver, request_mock: Mock, status: int, message: str,
) -> None:
    request_mock.return_value = _response(status, {"message": message})
    with pytest.raises(SandboxUnavailable) as error:
        asyncio.run(driver.resume_workspace(_REF))
    assert request_mock.call_count == 1
    assert message not in "".join(traceback.format_exception(error.value))


def test_ordinary_resume_keeps_existing_cache_and_conflict_semantics(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.side_effect = [
        _response(201, {"sandboxID": "ordinary"}),
        _response(409, {"message": _EXITED}),
    ]
    ref = asyncio.run(driver.create(_SPEC))
    assert asyncio.run(driver.resume(ref)) == ref
    with pytest.raises(SandboxUnavailable):
        asyncio.run(driver.resume(_REF))
    assert request_mock.call_count == 2


def test_workspace_orphan_inventory_includes_unknown_and_follows_all_pages(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    paused = {"sandboxID": "a", "metadata": _LABELS, "state": "paused"}
    unrelated = {"sandboxID": "b", "metadata": {"owner": "other"}, "state": "running"}
    unknown = {"sandboxID": "c", "metadata": _LABELS, "state": "unknown"}
    page = _response(200, [paused, unrelated])
    page.headers["x-next-token"] = "sbx-after-b"
    request_mock.side_effect = [page, _response(200, [unknown])]
    items = asyncio.run(driver.inventory(_LABELS, include_unknown=True))
    assert [(item.external_id, item.state) for item in items] == [
        ("a", "paused"), ("c", "unknown"),
    ]
    first, second = request_mock.call_args_list
    assert first.args == second.args == ("GET", f"{_API}/v2/sandboxes")
    params = {"state": "running,paused,unknown", "metadata": f"agentos-draft-volume={_VOLUME_ID}"}
    assert first.kwargs["params"] == params
    assert second.kwargs["params"] == {**params, "nextToken": "sbx-after-b"}
    assert first.kwargs["timeout"] == 3
    assert first.kwargs["allow_redirects"] is False


def test_ordinary_inventory_uses_sdk_default_state_filter(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.return_value = _response(200, [])
    assert asyncio.run(driver.inventory({"owner": "session"})) == []
    assert request_mock.call_args.kwargs["params"] == {}


@pytest.mark.parametrize("failure", ["http", "cursor", "missing_id", "bad_labels", "timeout"])
def test_orphan_inventory_never_returns_a_partial_list(
    driver: CubeSandboxDriver, request_mock: Mock, failure: str,
) -> None:
    page = _response(200, [{"sandboxID": "a", "metadata": _LABELS}])
    page.headers["x-next-token"] = "sbx-after-a"
    failures = {
        "http": _response(503, {"message": "private-response"}),
        "cursor": page,
        "missing_id": _response(200, [{"metadata": _LABELS}]),
        "bad_labels": _response(200, [{"sandboxID": "bad", "metadata": "bad"}]),
        "timeout": requests.Timeout("private-response"),
    }
    request_mock.side_effect = [page, failures[failure]]
    with pytest.raises(SandboxUnavailable) as error:
        asyncio.run(driver.inventory(_LABELS, include_unknown=True))
    assert request_mock.call_count == 2
    assert "private-response" not in "".join(traceback.format_exception(error.value))


def test_create_conflict_requires_matching_volume(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.side_effect = [_response(409, {}), _response(200, _INFO)]
    asyncio.run(driver.ensure_volume(_VOLUME_ID, create=True))
    assert [call.args for call in request_mock.call_args_list] == [
        ("POST", f"{_API}/volumes"),
        ("GET", f"{_API}/volumes/{_VOLUME_ID}"),
    ]


@pytest.mark.parametrize("field", ["name", "volumeID"])
def test_reject_other_volume_on_conflict(
    driver: CubeSandboxDriver, request_mock: Mock, field: str,
) -> None:
    mismatch = {**_INFO, field: "other"}
    request_mock.side_effect = [_response(409, {}), _response(200, mismatch)]
    with pytest.raises(SandboxUnavailable, match="标识不一致"):
        asyncio.run(driver.ensure_volume(_VOLUME_ID, create=True))
    assert request_mock.call_count == 2


def test_recovery_only_checks_the_existing_volume(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.side_effect = [_response(200, _INFO), _response(404, {})]
    asyncio.run(driver.ensure_volume(_VOLUME_ID, create=False))
    with pytest.raises(SandboxUnavailable, match="持久卷不存在"):
        asyncio.run(driver.ensure_volume(_VOLUME_ID, create=False))
    assert [call.args for call in request_mock.call_args_list] == [
        ("GET", f"{_API}/volumes/{_VOLUME_ID}"),
        ("GET", f"{_API}/volumes/{_VOLUME_ID}"),
    ]


def test_mount_failure_is_not_reported_as_a_lost_sandbox(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.return_value = _response(404, {"message": "volume missing"})
    with pytest.raises(SandboxUnavailable, match="持久卷不存在"):
        asyncio.run(driver.create(replace(_SPEC, volume_id=_VOLUME_ID)))


def test_provision_errors_do_not_leak_plugin_details_or_change_driver(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.return_value = _response(400, {"message": "private-plugin-details"})
    with pytest.raises(SandboxMisconfigured, match="JuiceFS") as error:
        asyncio.run(driver.ensure_volume(_VOLUME_ID, create=True))
    assert "private-plugin-details" not in "".join(traceback.format_exception(error.value))
    assert request_mock.call_count == 1


def test_destroy_is_idempotent_but_propagates_busy_volume(
    driver: CubeSandboxDriver, request_mock: Mock,
) -> None:
    request_mock.side_effect = [_response(204, {}), _response(404, {}), _response(409, {})]
    asyncio.run(driver.destroy_volume(_VOLUME_ID))
    asyncio.run(driver.destroy_volume(_VOLUME_ID))
    with pytest.raises(SandboxUnavailable, match="409"):
        asyncio.run(driver.destroy_volume(_VOLUME_ID))
    assert [call.args for call in request_mock.call_args_list] == [
        ("DELETE", f"{_API}/volumes/{_VOLUME_ID}"),
    ] * 3


@pytest.mark.parametrize("volume_id", ["", "a" * 129, "invalid/name"])
def test_invalid_volume_id_never_provisions_or_mounts_anonymous_storage(
    driver: CubeSandboxDriver, request_mock: Mock, volume_id: str,
) -> None:
    with pytest.raises(SandboxMisconfigured):
        asyncio.run(driver.ensure_volume(volume_id, create=True))
    with pytest.raises(SandboxMisconfigured):
        asyncio.run(driver.create(replace(_SPEC, volume_id=volume_id)))
    request_mock.assert_not_called()


def test_host_rejects_volumes_before_creating_a_directory(tmp_path: Path) -> None:
    host = HostSandboxDriver(tmp_path, log_max_bytes=1024, helper_timeout_seconds=3)
    with pytest.raises(SandboxUnsupported):
        asyncio.run(host.resume_workspace(SandboxRef("host", "unsupported")))
    with pytest.raises(SandboxUnsupported):
        asyncio.run(host.ensure_volume(_VOLUME_ID, create=True))
    with pytest.raises(SandboxUnsupported):
        asyncio.run(host.create(replace(_SPEC, volume_id=_VOLUME_ID)))
    with pytest.raises(SandboxUnsupported):
        asyncio.run(host.destroy_volume(_VOLUME_ID))
    assert not list(tmp_path.iterdir())
