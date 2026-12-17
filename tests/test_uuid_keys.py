"""验证实体主键和关联列的 UUID 类型及实际写入结果。"""

from uuid import UUID, uuid7

import pytest
from sqlalchemy import ColumnDefault, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession

import database.registry  # noqa: F401
from authorization.catalog import Permission
from authorization.models import PermissionRecord
from database.base import Base
from workspace.models import WorkspaceRecord


def test_entity_keys_and_foreign_keys_use_native_uuid() -> None:
    shared_keys = {
        "application.application_runtimes": "application.application_versions.id",
        "runtime.workflow_turns": "runtime.session_turns.id",
    }
    for table in Base.metadata.tables.values():
        for fk in table.foreign_keys:
            assert fk.parent.type.python_type is fk.column.type.python_type is UUID, fk

        if table.fullname == "application.application_version_ontology_bindings":
            assert list(table.primary_key.columns.keys()) == [
                "application_version_id",
                "ontology_release_id",
            ]
            assert all(
                key.foreign_keys and key.default is None for key in table.primary_key.columns
            )
            continue
        (key,) = table.primary_key.columns
        if table.fullname == "dataset.dataset_write_locks":
            assert key.name == "lock_key" and key.type.python_type is str
            continue
        assert isinstance(key.type, Uuid) and key.type.native_uuid and key.type.as_uuid, key
        if table.fullname in shared_keys:
            assert shared_keys[table.fullname] in {fk.target_fullname for fk in key.foreign_keys}
            assert key.default is None
            continue
        assert isinstance(key.default, ColumnDefault) and key.default.is_callable, key
        first, second = key.default.arg(None), key.default.arg(None)
        assert first.version == second.version == 7 and first != second, key


@pytest.mark.anyio
async def test_permission_catalog_keeps_codes_and_uuid7_keys(postgres: AsyncSession) -> None:
    permissions = list(await postgres.scalars(select(PermissionRecord)))
    assert set(Permission) <= {permission.code for permission in permissions}
    assert all(permission.id.version == 7 for permission in permissions)


@pytest.mark.anyio
async def test_workspace_uuid7_round_trip(postgres: AsyncSession) -> None:
    suffix = uuid7().hex
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="主键测试")
    postgres.add(workspace)
    await postgres.flush()
    workspace_id = workspace.id
    assert workspace_id.version == 7
    await postgres.refresh(workspace)
    assert workspace.id == workspace_id
    assert workspace.slug == suffix
