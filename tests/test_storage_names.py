"""存储名称与字典的契约；命令和载荷用替身核对，不碰开发环境中的键。"""

import hashlib
import json
import sys
from datetime import date
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid7

import pytest
from pydantic import ValidationError

from core import storage_names as names
from core.config import Settings, settings
from core.errors import AgentException
from core.redis_client import RedisClients
from core.run_events import RedisRunEventStore
from core.storage_catalog import describe, main
from harness.adapters.mcp.oauth_state import RedisOAuthStateStore
from harness.domain.mcp_oauth import McpOAuthPending
from memory.jobs.actions import RedisRetentionCoordinator
from ontology import actions as ontology
from ontology.schemas import OntologyPage

PREFIX = "agentos:qa-1"


@pytest.fixture(autouse=True)
def deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "storage_namespace", "qa-1")
    monkeypatch.setattr(settings, "minio_bucket", "agentos-qa-1-objects")


def test_storage_settings_and_template(monkeypatch: pytest.MonkeyPatch) -> None:
    # 部分 SDK 导入时会把 .env 写进进程环境；测默认值时隔离显式桶名。
    monkeypatch.delenv("AGENTOS_MINIO_BUCKET", raising=False)
    config = Settings(_env_file=None, storage_namespace="stage-2")
    assert config.minio_bucket == "agentos-stage-2-objects"
    template = Settings(_env_file=".env.example")
    assert template.minio_bucket == f"agentos-{template.storage_namespace}-objects"
    assert Settings(minio_bucket="qa-objects").minio_bucket == "qa-objects"
    assert Settings(minio_bucket="").minio_bucket == ""
    for value in ("", "qa:1", "a--b", "a-", "-b", "prod/other", "Dev", "a" * 33):
        with pytest.raises(ValidationError):
            Settings(storage_namespace=value)
    with pytest.raises(ValidationError):
        Settings(minio_bucket="Invalid/Name")
    with pytest.raises(ValidationError):
        Settings(minio_bucket="bad..name")


@pytest.mark.anyio
async def test_stream_writes_and_ttl_use_the_same_pair() -> None:
    clients = RedisClients(command=MagicMock(), blocking=AsyncMock())
    store = RedisRunEventStore(clients, maxlen=500)
    pipe = Mock(execute=AsyncMock(return_value=["10-0", 1]))
    clients.command.pipeline.return_value.__aenter__.return_value = pipe
    run_id = str(uuid7())
    events = f"{PREFIX}:run:execution:{run_id}:events"
    snapshot = f"{PREFIX}:run:execution:{run_id}:projection"
    data = '{"type":"run_started"}'
    state = '{"last_offset":1}'
    assert await store.append(run_id, data, state) == "10-0"
    clients.command.pipeline.assert_called_once_with(transaction=True)
    pipe.xadd.assert_called_once_with(events, {"data": data}, maxlen=500, approximate=True)
    pipe.hset.assert_called_once_with(snapshot, mapping={"state": state})
    pipe.execute.return_value = [state, [("10-0", {"data": data})]]
    capture = await store.capture(run_id)
    assert capture.projection == {"last_offset": 1}
    assert capture.entries == [("10-0", {"type": "run_started"})]
    pipe.hget.assert_called_once_with(snapshot, "state")
    pipe.xrange.assert_called_once_with(events, "-", "+")
    await store.expire(run_id, 6)
    await store.persist(run_id)
    assert [c.args for c in pipe.pexpire.call_args_list] == [(events, 6000), (snapshot, 6000)]
    assert [c.args for c in pipe.persist.call_args_list] == [(events,), (snapshot,)]
    assert "Stream" in describe(events)[0]
    assert "TurnState" in describe(snapshot)[0]


@pytest.mark.anyio
async def test_team_stream_only_uses_its_notification_key() -> None:
    clients = RedisClients(command=MagicMock(), blocking=AsyncMock())
    store = RedisRunEventStore(clients, maxlen=500)
    pipe = Mock(execute=AsyncMock(return_value=["10-0"]))
    clients.command.pipeline.return_value.__aenter__.return_value = pipe
    session_id = uuid7()
    team_id = names.team_stream_key(session_id)
    team = f"{PREFIX}:team:session:{session_id}:events"
    data = '{"type":"team_activation"}'
    assert await store.append(team_id, data) == "10-0"
    pipe.xadd.assert_called_once_with(team, {"data": data}, maxlen=500, approximate=True)
    await store.expire(team_id, 30)
    await store.persist(team_id)
    pipe.pexpire.assert_called_once_with(team, 30000)
    pipe.persist.assert_called_once_with(team)
    clients.command.xrange = AsyncMock(return_value=[("10-0", {"data": data})])
    capture = await store.capture(team_id)
    assert capture.entries == [("10-0", {"type": "team_activation"})]
    assert capture.projection is None
    clients.command.xrange.assert_awaited_once_with(team, "-", "+")
    with pytest.raises(AgentException, match="团队通知流不能写入运行快照"):
        await store.append(team_id, data, "{}")
    assert pipe.execute.await_count == 3
    pipe.hset.assert_not_called()
    pipe.hget.assert_not_called()
    clients.blocking.xread.return_value = []
    assert await store.wait(team_id, "0-0", timeout_ms=200, count=5) == []
    clients.blocking.xread.assert_awaited_once_with({team: "0-0"}, count=5, block=200)
    assert "团队通知" in describe(team)[0]


@pytest.mark.anyio
async def test_redis_oauth_state_and_retention_use_distinct_names() -> None:
    redis = AsyncMock()
    clients = RedisClients(command=redis, blocking=AsyncMock())
    store = RedisOAuthStateStore(clients)
    state = "test-state"
    digest = hashlib.sha256(state.encode()).hexdigest()
    key = f"{PREFIX}:mcp:oauth:state:{digest}"
    pending = McpOAuthPending(
        uuid7(), uuid7(), uuid7(), 4, "issuer", {}, "resource", "uri", "client", "test"
    )
    await store.put(state, pending, ttl_seconds=600)
    raw = json.dumps(pending.to_dict(), ensure_ascii=False)
    redis.set.assert_awaited_once_with(key, raw, ex=600)
    redis.getdel.side_effect = [raw, None]
    assert await store.take(state) == pending
    assert await store.take(state) is None
    assert [c.args for c in redis.getdel.await_args_list] == [(key,), (key,)]
    assert digest not in describe(key)[0]
    assert "一次性" in describe(key)[0]

    retention = RedisRetentionCoordinator(clients)
    assert await retention.try_acquire(55)
    redis.set.assert_awaited_with(f"{PREFIX}:memory:retention:lock", "1", nx=True, ex=55)
    space_id = uuid7()
    redis.get.return_value = str(space_id)
    assert await retention.load_cursor() == space_id
    await retention.save_cursor(space_id)
    redis.get.assert_awaited_once_with(f"{PREFIX}:memory:retention:cursor")
    redis.set.assert_awaited_with(f"{PREFIX}:memory:retention:cursor", str(space_id))
    assert "周期锁" in describe(f"{PREFIX}:memory:retention:lock")[0]
    assert "Space ID" in describe(f"{PREFIX}:memory:retention:cursor")[0]


@pytest.mark.anyio
async def test_ontology_cache_key_is_scoped_and_invalidation_changes_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis = AsyncMock()
    monkeypatch.setattr(ontology, "_redis", redis)
    monkeypatch.setattr(ontology, "_redis_failed_at", float("-inf"))
    monkeypatch.setattr(ontology, "_cache_enabled", Mock(return_value=True))
    result = OntologyPage(items=[], total=0, page=1, page_size=11)
    load = AsyncMock(return_value=result)
    params = (uuid7(), "含:搜索/词", None, 1, 11)
    key = names.ontology_cache_key("list", "0", params)
    assert key.startswith(f"{PREFIX}:ontology:cache:entry:list:0:")
    assert len(key.split(":")[-1]) == 64 and "搜索" not in key
    assert key != names.ontology_cache_key("list", "0", (uuid7(), *params[1:]))
    assert key != names.ontology_cache_key("list", "1", params)
    assert key != names.ontology_cache_key("detail", "0", params)
    redis.get.side_effect = [None, None, "0", result.model_dump_json()]
    assert await ontology.cached("list", params, 60, load, OntologyPage) == result
    assert redis.set.await_args.args[0] == key
    assert json.loads(redis.set.await_args.args[1]) == result.model_dump()
    assert redis.set.await_args.kwargs == {"ex": 60}
    assert await ontology.cached("list", params, 60, load, OntologyPage) == result
    load.assert_awaited_once()
    await ontology.invalidate()
    generation = f"{PREFIX}:ontology:cache:generation"
    assert redis.get.await_args_list[0].args == (generation,)
    redis.incr.assert_awaited_once_with(generation)
    assert "本体分页列表" in describe(key)[0]
    assert "失效计数" in describe(generation)[0]


def test_catalog_matches_bucket_objects_and_rejects_other_deployments() -> None:
    bucket = "agentos-qa-1-objects"
    assert len(describe(bucket)) == 7
    assert describe(f"{bucket}/") == describe(bucket)
    assert len(describe("dataset/")) == 3
    pipeline_id = uuid7()
    workspace_id = uuid7()
    asset_id = uuid7()
    prefix = f"dataset/pipeline/{pipeline_id}"
    assert len(describe(f"{bucket}/{prefix}/")) == 2
    assert "文件资产" in describe(f"{prefix}/file-asset/preview/2026/03/")[0]
    assert not describe("dataset/pipeline/abc/")
    assert not describe("dataset/pipeline/12/")
    assert "通用附件" in describe(f"{bucket}/artifact/workspace/{workspace_id}/{uuid7()}")[0]
    source = f"application/workspace/{workspace_id}/source/{'a' * 64}.zip"
    assert "应用全量源码 ZIP" in describe(source)[0]
    assert "导入原件" in describe(f"dataset/import/job/{uuid7()}/source.csv")[0]
    assert "试运行" in describe(f"{prefix}/dry-run/id.json")[0]
    asset = names.pipeline_file_asset_key(
        pipeline_id, "run", date(2026, 3, 7), "task-run-8", asset_id, "pdf"
    )
    assert asset == f"{prefix}/file-asset/run/2026/03/07/task-run-8/{asset_id}.pdf"
    assert "文件资产" in describe(asset)[0]
    assert not describe("agentos:other:memory:retention:lock")
    assert not describe("agentos-other-objects/" + asset)
    assert not describe(f"{bucket}/other/foo")
    assert not describe("unknown")


def test_catalog_cli_shows_effective_names_without_echoing_arguments(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(settings, "memory_retention_interval_seconds", 123)
    monkeypatch.setattr(sys, "argv", ["storage_catalog"])
    assert main() == 0
    output = capsys.readouterr().out
    assert f"{PREFIX}:run:execution:{{run_id}}:events" in output.splitlines()
    assert f"{PREFIX}:application:build:{{build_id}}:logs" in output.splitlines()
    assert "清理间隔为 123 秒" in output
    assert output.count("MinIO 业务桶") == 1

    query = names.ontology_cache_key("list", "3", (21, "不回显搜索词", None, 1, 11))
    monkeypatch.setattr(sys, "argv", ["storage_catalog", query])
    assert main() == 0
    output = capsys.readouterr().out
    assert "本体分页列表" in output and query not in output
    monkeypatch.setattr(sys, "argv", ["storage_catalog", "不回显未识别的名称"])
    assert main() == 1
    result = capsys.readouterr()
    assert not result.out and "未匹配" in result.err and "不回显" not in result.err
