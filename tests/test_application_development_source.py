"""验证主 Agent 在指定草稿上的读取与模板文件约束。"""

import io
import zipfile
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest

from application import actions
from application.service import ApplicationService
from core.errors import AgentException

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    "version_type,expected,allowed",
    [("draft", 0, False), ("draft", 1, True), ("release", 1, False)],
)
async def test_read_source_checks_version_and_sequence(
    monkeypatch: pytest.MonkeyPatch, version_type: str, expected: int, allowed: bool
) -> None:
    service = ApplicationService(AsyncMock())
    application_id, version_id, source_id = uuid7(), uuid7(), uuid7()
    version = SimpleNamespace(
        version_type=version_type, id=version_id, edit_sequence=1, source_artifact_id=source_id
    )
    repo = AsyncMock()
    repo.get_version.return_value = version
    repo.get_artifact.return_value = SimpleNamespace(id=source_id)
    service.repo = repo
    read = AsyncMock(return_value=b"source")
    monkeypatch.setattr(actions, "read_source", read)
    args = (uuid7(), uuid7(), application_id, version_id, expected)
    if allowed:
        assert await service.get_development_source(*args) == b"source"
        read.assert_awaited_once_with(repo.get_artifact.return_value)
    else:
        with pytest.raises(AgentException) as error:
            await service.get_development_source(*args)
        assert error.value.status_code == 409
        read.assert_not_awaited()
    repo.get_version.assert_awaited_once_with(application_id, version_id, lock=False)


async def test_template_files_are_immutable_and_zip_is_deterministic() -> None:
    baseline = actions.template_source()
    names = actions.template_manifest()["protected_files"]
    assert actions.normalize_source(baseline, baseline, names) == baseline
    with zipfile.ZipFile(io.BytesIO(baseline)) as source:
        editable = {
            name: source.read(name) for name in reversed(source.namelist()) if name not in names
        }
    assert actions.normalize_source(actions._archive(editable), baseline, names) == baseline
    for name in names:
        modified = actions._archive({**editable, name: b"changed"})
        with pytest.raises(AgentException) as error:
            actions.normalize_source(modified, baseline, names)
        assert error.value.error_code == "application_file_protected"
