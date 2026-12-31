"""首次安装凭据交付与工作区创建参数校验。"""

import asyncio
from functools import partial
from io import UnsupportedOperation
from pathlib import Path
from stat import S_IMODE
from tempfile import NamedTemporaryFile
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from installation import actions
from installation.service import InstallationResult, InstallationService
from workspace.schemas import WorkspaceCreateRequest

SAMPLE_PASSWORD = "synthetic-test-value"


@pytest.fixture
def installation_db(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncMock:
    created = InstallationResult(
        created=True,
        admin_email="admin@example.org",
        admin_username="admin",
        initial_password=SAMPLE_PASSWORD,
    )
    install = AsyncMock(side_effect=(created, InstallationResult(created=False)))
    monkeypatch.setattr(InstallationService, "ensure_initial_installation", install)
    monkeypatch.setattr(actions, "NamedTemporaryFile", partial(NamedTemporaryFile, dir=tmp_path))
    return AsyncMock(spec=AsyncSession)


def test_initial_password_file_is_private_and_written_once(
    installation_db: AsyncMock,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    asyncio.run(actions.initialize_admin(installation_db))
    installation_db.commit.assert_awaited_once()
    (path,) = tmp_path.iterdir()
    assert S_IMODE(path.stat().st_mode) == 0o600
    assert path.read_text() == SAMPLE_PASSWORD
    (record,) = [entry for entry in caplog.records if entry.name == actions.logger.name]
    assert vars(record)["password_file"] == str(path)
    assert SAMPLE_PASSWORD not in str(vars(record))

    # 管理员取回并删除文件后，重启不应重新生成。
    path.unlink()
    caplog.clear()
    asyncio.run(actions.initialize_admin(installation_db))
    assert installation_db.commit.await_count == 2
    assert not any(tmp_path.iterdir())
    assert not any(entry.name == actions.logger.name for entry in caplog.records)


def test_commit_failure_removes_password_file(installation_db: AsyncMock, tmp_path: Path) -> None:
    installation_db.commit.side_effect = RuntimeError("提交失败")
    with pytest.raises(RuntimeError, match="提交失败"):
        asyncio.run(actions.initialize_admin(installation_db))
    assert not any(tmp_path.iterdir())


def test_password_write_failure_prevents_commit(
    installation_db: AsyncMock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 只读句柄让写入在文件创建之后失败，验证残留文件也会清理。
    read_only = NamedTemporaryFile(mode="r", dir=tmp_path, delete=False)
    monkeypatch.setattr(actions, "NamedTemporaryFile", Mock(return_value=read_only))
    with pytest.raises(UnsupportedOperation):
        asyncio.run(actions.initialize_admin(installation_db))
    installation_db.commit.assert_not_awaited()
    assert not any(tmp_path.iterdir())


@pytest.mark.parametrize("field", ["name", "slug", "display_name"])
def test_workspace_rejects_blank_required_field(field: str) -> None:
    values = {"name": "研发", "slug": "research", "display_name": "研发"}
    values[field] = " \t "
    with pytest.raises(ValidationError) as caught:
        WorkspaceCreateRequest.model_validate(values)
    assert caught.value.errors()[0]["loc"] == (field,)


def test_workspace_description_limit_after_trimming() -> None:
    values = {"name": " 研发 ", "slug": " research ", "display_name": " 研发 "}
    payload = WorkspaceCreateRequest.model_validate(values)
    assert (payload.name, payload.slug, payload.display_name) == ("研发", "research", "研发")
    assert payload.description is None
    values["description"] = " " + "甲" * 500 + " "
    assert WorkspaceCreateRequest.model_validate(values).description == "甲" * 500
    values["description"] = "甲" * 501
    with pytest.raises(ValidationError) as caught:
        WorkspaceCreateRequest.model_validate(values)
    assert caught.value.errors()[0]["loc"] == ("description",)
