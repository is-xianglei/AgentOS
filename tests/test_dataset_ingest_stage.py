"""取数、校验和排序必须在收尾事务开始前结束，异常或取消时释放临时资源。"""

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import ExitStack
from tempfile import TemporaryFile
from typing import Any, BinaryIO
from uuid import uuid4

import pytest

from core.errors import AgentException
from dataset.pipeline import batches
from dataset.tasks.ingest import IngestBaseline, IngestRequest, LakeIngest


@pytest.fixture
def files(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[BinaryIO]]:
    opened: list[BinaryIO] = []

    with ExitStack() as stack:

        def track_file() -> BinaryIO:
            handle = stack.enter_context(TemporaryFile())
            opened.append(handle)
            return handle

        monkeypatch.setattr(batches, "_BUFFER_KEYS", 1)
        monkeypatch.setattr(batches, "TemporaryFile", track_file)
        yield opened


def _request(rows: AsyncIterator[list[dict[str, Any]]]) -> IngestRequest:
    key = {
        "field_name": "员工编号",
        "field_key": "id",
        "source_key": "raw_id",
        "field_type": "integer",
        "is_primary_key": True,
    }
    return IngestRequest(
        workspace_id=uuid4(),
        write_mode="append",
        skip_empty=True,
        soft_delete_column="",
        cursor_column="id",
        definitions=(key,),
        engine_columns=("raw_id",),
        rows=rows,
    )


def test_staging_finishes_source_before_exposing_sorted_rows(files: list[BinaryIO]) -> None:
    events: list[str] = []

    async def read() -> AsyncIterator[list[dict[str, Any]]]:
        try:
            yield []
            for value in (8, 9, 10):
                events.append(str(value))
                yield [{"raw_id": value}]
        finally:
            events.append("已关闭")

    async def run() -> None:
        baseline = IngestBaseline(None, None, "员工")
        async with LakeIngest.stage(baseline, _request(read())) as staged:
            assert events == ["8", "9", "10", "已关闭"]
            assert any(not file.closed for file in files)
            assert staged.row_count == 3
            assert staged.gate.watermark == "10"
            assert [row["id"] for _, row in staged.incoming] == ["10", "8", "9"]
        assert all(file.closed for file in files)

    asyncio.run(run())


@pytest.mark.parametrize("cancel", [False, True])
def test_staging_releases_source_and_files_on_invalid_batch_or_cancellation(
    files: list[BinaryIO], cancel: bool
) -> None:
    async def run() -> None:
        waiting = asyncio.Event()
        closed = asyncio.Event()

        async def read() -> AsyncIterator[list[dict[str, Any]]]:
            try:
                yield [{"raw_id": 1}, {"raw_id": 2}]
                waiting.set()
                if cancel:
                    await asyncio.Event().wait()
                yield [{"unexpected": 3}]
            finally:
                closed.set()

        async def collect() -> None:
            baseline = IngestBaseline(None, None, "员工")
            async with LakeIngest.stage(baseline, _request(read())):
                pytest.fail("只读完部分批次时不应进入收尾阶段")

        task = asyncio.create_task(collect())
        if cancel:
            await asyncio.wait_for(waiting.wait(), timeout=3)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(AgentException, match="缺少已发布的输出列"):
                await task
        assert closed.is_set()
        assert files and all(file.closed for file in files)

    asyncio.run(run())
