"""流水线跨批整行排序的内存、临时文件和异常清理。"""

import asyncio
import threading
from collections.abc import Iterator
from contextlib import ExitStack
from tempfile import TemporaryFile
from typing import BinaryIO
from unittest.mock import Mock

import pytest

from dataset.pipeline import batches
from dataset.pipeline.batches import SortedRows
from dataset.rows import Row, row_pk


@pytest.fixture
def files(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[BinaryIO]]:
    opened: list[BinaryIO] = []
    with ExitStack() as cleanup:

        def track_file() -> BinaryIO:
            handle = cleanup.enter_context(TemporaryFile())
            opened.append(handle)
            return handle

        monkeypatch.setattr(batches, "TemporaryFile", track_file)
        yield opened


@pytest.mark.parametrize("repeat_at", [8, 29, 30])
def test_sorted_rows_keep_duplicates_across_merged_runs_and_last_batch(
    monkeypatch: pytest.MonkeyPatch, files: list[BinaryIO], repeat_at: int
) -> None:
    monkeypatch.setattr(batches, "_BUFFER_KEYS", 3)
    keys = ["0" if index == repeat_at else str(index) for index in range(31)]
    with SortedRows() as spool:
        for key in keys:
            spool.add(key, {})
        assert [key for key, _ in spool] == sorted(keys)
        assert sum(not file.closed for file in files) == 2
    assert all(file.closed for file in files)


def test_byte_limit_handles_key_larger_than_buffer(
    monkeypatch: pytest.MonkeyPatch, files: list[BinaryIO]
) -> None:
    monkeypatch.setattr(batches, "_BUFFER_BYTES", 128)
    long_key = "主键\n" * 5000
    keys = [long_key, "短值", long_key]
    with SortedRows() as spool:
        for key in keys:
            spool.add(key, {})
        assert files
        assert [key for key, _ in spool] == sorted(keys)
    assert all(file.closed for file in files)


def test_processing_error_closes_all_runs(
    monkeypatch: pytest.MonkeyPatch, files: list[BinaryIO]
) -> None:
    monkeypatch.setattr(batches, "_BUFFER_KEYS", 1)
    with pytest.raises(RuntimeError, match="读取中断"), SortedRows() as spool:
        for index in range(8):
            spool.add(str(index), {})
        raise RuntimeError("读取中断")
    assert files and all(file.closed for file in files)


def test_sorted_rows_keep_small_batches_in_memory(files: list[BinaryIO]) -> None:
    with SortedRows() as spool:
        assert list(spool) == []
        row: Row = {"字段": "旧值", "空值": None, "空串": ""}
        spool.add("2", row)
        row["字段"] = "新值"
        spool.add("10", row)
        assert list(spool) == [
            ("10", row),
            ("2", {"字段": "旧值", "空值": None, "空串": ""}),
        ]
    assert not files


def test_sorted_rows_merge_runs_in_python_key_order(
    monkeypatch: pytest.MonkeyPatch, files: list[BinaryIO]
) -> None:
    monkeypatch.setattr(batches, "_BUFFER_KEYS", 2)
    keys = ["🐟", "a\n", "a", "\t", "\x00", "甲", "ab", "", "a\t", "\\", "\r", "a", "a", "甲"]
    rows: list[Row] = [
        {"字段\t": f"{index}\r\n\x00🐟", "空值": None, "主键": key}
        for index, key in enumerate(keys)
    ]
    with SortedRows() as spool:
        for key, row in zip(keys, rows, strict=True):
            spool.add(key, row)
        spool.add(keys[0], rows[0])
        result = list(spool)
        assert [key for key, _ in result] == sorted([*keys, keys[0]])
        assert all(key == row["主键"] for key, row in result)
        assert sorted(str(row["字段\t"]) for _, row in result) == sorted(
            str(row["字段\t"]) for row in [*rows, rows[0]]
        )
        assert list(spool) == result
    assert files and all(file.closed for file in files)


def test_large_rows_spill_and_close_after_partial_iteration(
    monkeypatch: pytest.MonkeyPatch, files: list[BinaryIO]
) -> None:
    monkeypatch.setattr(batches, "_BUFFER_BYTES", 128)
    large_row = {"姓名": "员工\t\n" * 5000}
    with SortedRows() as spool:
        spool.add("1", large_row)
        spool.add("2", {})
        assert files
        reader = iter(spool)
        assert next(reader) == ("1", large_row)
    assert all(file.closed for file in files)


@pytest.mark.parametrize("keys", [(), ("id",), ("dept", "id")])
def test_extend_dispatches_once_per_nonempty_batch(
    monkeypatch: pytest.MonkeyPatch, keys: tuple[str, ...]
) -> None:
    async def run() -> None:
        loop = asyncio.get_running_loop()
        submit = Mock(wraps=loop.run_in_executor)
        monkeypatch.setattr(loop, "run_in_executor", submit)
        monkeypatch.setattr(batches, "_BUFFER_KEYS", 1)
        rows: list[Row] = [
            {"id": "3", "dept": "甲"},
            {"id": "1", "dept": "乙"},
            {"id": "2", "dept": "甲"},
        ]
        with SortedRows() as spool:
            await spool.extend(rows[:2], keys)
            await spool.extend([], keys)
            await spool.extend(rows[2:], keys)
            assert submit.call_count == 2
            assert list(spool) == sorted((row_pk(row, keys), row) for row in rows)

    asyncio.run(run())


def test_extend_finishes_background_write_before_cancellation_cleanup(
    monkeypatch: pytest.MonkeyPatch, files: list[BinaryIO]
) -> None:
    async def run() -> None:
        loop = asyncio.get_running_loop()
        event_thread = threading.get_ident()
        writing = asyncio.Event()
        release = threading.Event()
        add = SortedRows.add

        def pause_after_spill(spool: SortedRows, key: str, row: Row) -> None:
            assert threading.get_ident() != event_thread
            add(spool, key, row)
            if key == "2":
                loop.call_soon_threadsafe(writing.set)
                assert release.wait(timeout=5)
                assert not files[-1].closed

        async def write() -> None:
            with SortedRows() as spool:
                rows = [{"id": "1"}, {"id": "2"}]
                await spool.extend(rows, ("id",))

        monkeypatch.setattr(batches, "_BUFFER_KEYS", 1)
        monkeypatch.setattr(SortedRows, "add", pause_after_spill)
        task = asyncio.create_task(write())
        try:
            await asyncio.wait_for(writing.wait(), timeout=3)
            for _ in range(2):
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert files and all(file.closed for file in files)

    asyncio.run(run())


def test_extend_closes_incomplete_run_on_write_error(
    monkeypatch: pytest.MonkeyPatch, files: list[BinaryIO]
) -> None:
    monkeypatch.setattr(batches, "_BUFFER_KEYS", 1)
    fail = Mock(side_effect=OSError("写入中断"))
    monkeypatch.setattr(SortedRows, "_ordered_lines", fail)
    rows = [{"id": "1"}, {"id": "2"}]
    with pytest.raises(OSError, match="写入中断"), SortedRows() as spool:
        asyncio.run(spool.extend(rows, ("id",)))
    assert files and all(file.closed for file in files)
