"""在专用 PostgreSQL 的回滚事务中验证探索工具跨轮预览和整批保存。"""

import asyncio
import json
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from dataset.models import DatasetRecord, DatasetVersionRecord
from harness.domain.tool import Tool, ToolCallKey, ToolContext
from ontology import snapshot as snap
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND
from ontology.exploration.schemas import ExplorationState
from ontology.exploration.tools import (
    ApplyDataMappingsTool,
    GetMappingContextTool,
    PreviewDataMappingsTool,
    SearchMappingSourcesTool,
)
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.service import revision_of
from session.models import SessionContextRecord, SessionRecord, SessionTurnRecord
from workspace.service import WorkspaceService


async def _call(
    db: AsyncSession, turn: SessionTurnRecord, tool: Tool, **kwargs: Any,
) -> dict[str, Any]:
    ctx = ToolContext(
        session_id=turn.session_id, user_id=turn.user_id, workspace_id=turn.workspace_id,
        turn_id=turn.id, db=db, profile="lead", call=ToolCallKey(turn.id, "lead", str(uuid7())),
    )
    output = await tool.execute(kwargs, ctx)
    assert not output.is_error, output.text
    return json.loads(output.text)


async def _verify_flow(db: AsyncSession, permissions: AsyncMock) -> None:
    workspace, user = uuid7(), uuid7()
    ontology = OntologyRecord(id=uuid7(), workspace_id=workspace, domain_id=uuid7(), name="航线")
    node, link = str(uuid7()), str(uuid7())
    identity = {"id": "p", "name": "code", "type": "string", "required": True}
    obj = {"id": node, "name": "station", "primary_key": "code", "properties": [identity]}
    edge = {
        "id": link, "name": "next_station", "source_object_type_id": node,
        "target_object_type_id": node, "properties": [],
    }
    snapshot = snap.normalize_snapshot({"object_types": [obj], "link_types": [edge]})
    version = OntologyVersionRecord(
        id=uuid7(), ontology_id=ontology.id, version_number="0.1", node_kind="draft",
        lifecycle_status="editing", snapshot=snapshot, snapshot_hash=snap.snapshot_hash(snapshot),
    )
    session = SessionRecord(id=uuid7(), user_id=user, workspace_id=workspace)
    state = ExplorationState(
        ontology_id=ontology.id, ontology_name=ontology.name,
        version_id=version.id, version_number=version.version_number,
    )
    context = SessionContextRecord(
        id=uuid7(), session_id=session.id, kind=EXPLORATION_KIND, target_kind=TARGET_KIND,
        target_id=version.id, state=state.model_dump(mode="json"),
    )
    turn = SessionTurnRecord(
        session_id=session.id, user_id=user, workspace_id=workspace,
        context_id=context.id, started_message_id=uuid7(),
    )
    columns = [{"name": name, "type": "string"} for name in ("a", "b", "c")]
    source = DatasetRecord(
        id=uuid7(), name="航站表", workspace_id=workspace, source="upload", kind="raw",
        latest_version_id=uuid7(), columns=columns, primary_key="a",
    )
    first = DatasetVersionRecord(
        id=source.latest_version_id, dataset_id=source.id, columns=columns,
        version_no=1, checksum="first",
    )
    db.add_all([ontology, version, session, context, turn, source, first])
    await db.flush()

    search = await _call(db, turn, SearchMappingSourcesTool(), kind="dataset", search="航站")
    assert search["items"][0]["datasets"][0]["id"] == str(source.id)
    read, preview, apply = GetMappingContextTool(), PreviewDataMappingsTool(), ApplyDataMappingsTool()
    current = await _call(db, turn, read, dataset_ids=[source.id], limit=1)
    assert current["targets"][0]["id"] == node and current["next_offset"] == 1
    assert current["datasets"][0]["primary_key"] == ["a"]
    assert current["revision"] == revision_of(version)
    mapping = {
        "dataset_id": source.id, "object_type_id": node,
        "bindings": [{"column": "a", "property": "code"}],
    }
    relation = {"link_type_id": link, "edge_dataset_id": source.id, "src_key": "a", "tgt_key": "b"}
    plan = {"base_revision": current["revision"], "objects": [mapping], "links": [relation]}
    old = await _call(db, turn, preview, **plan)
    pending = await _call(db, turn, preview, **plan)
    assert old["preview_id"] != pending["preview_id"] and not pending["saved"]
    assert [entry["kind"] for entry in pending["changes"]] == ["object", "link"]
    turn.status = "completed"
    turn.completed_at = datetime.now(UTC)
    turn.completed_message_id = uuid7()
    second = SessionTurnRecord(
        session_id=session.id, user_id=user, workspace_id=workspace,
        context_id=context.id, started_message_id=uuid7(), predecessor_id=turn.id,
    )
    db.add(second)
    await db.commit()
    await db.refresh(context)
    await db.refresh(version)
    assert version.revision == 0 and version.snapshot == snapshot
    assert context.state["pending_mapping"]["preview_id"] == pending["preview_id"]

    params = {"preview_id": pending["preview_id"], "confirm": True}
    with pytest.raises(AgentException, match="活跃轮次"):
        await _call(db, turn, apply, **params)
    with pytest.raises(AgentException, match="方案已失效"):
        await _call(db, second, apply, preview_id=old["preview_id"], confirm=True)
    restored = await _call(db, second, read, include_preview=True)
    assert restored["preview_id"] == pending["preview_id"]
    assert restored["preview"]["links"][0]["tgt_key"] == "b"
    permissions.side_effect = [None, AgentException.message("禁止写入", status_code=403)]
    with pytest.raises(AgentException, match="禁止写入"):
        await _call(db, second, apply, **params)
    assert permissions.await_args and permissions.await_args.args[-1] == Permission.ONTOLOGY_WRITE
    permissions.side_effect = None
    context.target_id = uuid7()
    await db.flush()
    with pytest.raises(AgentException, match="绑定不一致"):
        await _call(db, second, apply, **params)
    context.target_id = version.id
    await db.flush()
    assert version.revision == 0 and version.snapshot == snapshot

    saved = await _call(db, second, apply, **params)
    await db.commit()
    await db.refresh(context)
    await db.refresh(version)
    assert saved["saved"] and not saved["trial_run"] and version.lifecycle_status == "editing"
    assert saved["object_changes"] == saved["link_changes"] == 1
    assert version.revision == 1 and saved["revision"] == revision_of(version)
    assert "pending_mapping" not in context.state
    assert version.snapshot["mappings"][0]["field_mapping"]["__primary_key__"] == "a"
    assert version.snapshot["link_mappings"][0]["tgt_key"] == "b"
    with pytest.raises(AgentException, match="方案已失效"):
        await _call(db, second, apply, **params)
    page = await _call(db, second, read, target_ids=[link])
    assert not page["mappings"] and page["link_mappings"] == version.snapshot["link_mappings"]
    plan["base_revision"] = saved["revision"]
    unchanged = await _call(db, second, preview, **plan)
    assert unchanged["unchanged"] and unchanged["preview_id"] is None
    assert version.revision == 1

    relation["tgt_key"] = "c"
    with pytest.raises(AgentException, match="请核实是否改接"):
        await _call(db, second, preview, **plan)
    changed = await _call(db, second, preview, **plan, overwrite=True)
    update = {"preview_id": changed["preview_id"], "confirm": True}
    source.latest_version_id = uuid7()
    new_version = DatasetVersionRecord(
        id=source.latest_version_id, dataset_id=source.id, columns=columns,
        version_no=2, checksum="second",
    )
    db.add(new_version)
    await db.flush()
    with pytest.raises(AgentException, match="数据集版本或字段已变化"):
        await _call(db, second, apply, **update)
    assert version.snapshot["link_mappings"][0]["tgt_key"] == "b" and version.revision == 1
    changed = await _call(db, second, preview, **plan, overwrite=True)
    # 模拟其他编辑者保存，故意保留当前会话里的旧 ORM 缓存。
    stmt = sa.update(OntologyVersionRecord).where(OntologyVersionRecord.id == version.id)
    await db.execute(stmt.values(revision=2).execution_options(synchronize_session=False))
    assert version.revision == 1
    with pytest.raises(AgentException, match="草稿已更新"):
        await _call(db, second, apply, preview_id=changed["preview_id"], confirm=True)
    await db.refresh(version)
    assert version.revision == 2 and version.snapshot["link_mappings"][0]["tgt_key"] == "b"


async def _run_postgres(permissions: AsyncMock) -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_mapping_tools_{uuid7().hex}"
    schemas = {"dataset": schema, "ontology": schema, "runtime": schema}
    engine = build_engine(config).execution_options(schema_translate_map=schemas)
    records = (
        OntologyRecord, OntologyVersionRecord, DatasetRecord, DatasetVersionRecord,
        SessionRecord, SessionContextRecord, SessionTurnRecord,
    )
    try:
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            for record in records:
                definition = record.__table__
                assert isinstance(definition, sa.Table)
                table = sa.schema.CreateTable(definition, include_foreign_key_constraints=[])
                await conn.execute(table)
            # 各轮提交保存点，最外层测试事务随连接关闭回滚。
            async with AsyncSession(
                conn, join_transaction_mode="create_savepoint", expire_on_commit=False,
            ) as db:
                await _verify_flow(db, permissions)
    finally:
        await engine.dispose()


def test_mapping_tools_across_turns(monkeypatch: pytest.MonkeyPatch) -> None:
    permissions = AsyncMock()
    monkeypatch.setattr(AuthorizationService, "require", permissions)
    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))
    asyncio.run(_run_postgres(permissions))
