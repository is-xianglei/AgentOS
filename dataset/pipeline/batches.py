"""流水线跨批排序，只保留一批待排序的数据和归并时的各段首行。"""

import asyncio
import json
from binascii import hexlify, unhexlify
from collections.abc import Iterator, Sequence
from contextlib import ExitStack
from heapq import merge
from tempfile import TemporaryFile
from types import TracebackType
from typing import BinaryIO, Self

from dataset.rows import Row, row_pk

_BUFFER_KEYS = 100_000
_BUFFER_BYTES = 8 * 1024 * 1024


class SortedRows:
    """按 Python 字符串键升序逐行读取，保留同键的所有行。

    小批数据直接排序，超过行数或字节限额时分段写入匿名临时文件。
    """

    def __init__(self) -> None:
        self._lines: list[bytes] = []
        self._size = 0
        self._runs: dict[int, BinaryIO] = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._lines.clear()
        self._size = 0
        with ExitStack() as stack:
            for run in self._runs.values():
                stack.enter_context(run)
            self._runs.clear()

    def _add_line(self, line: bytes) -> None:
        if self._lines and (
            len(self._lines) >= _BUFFER_KEYS or self._size + len(line) > _BUFFER_BYTES
        ):
            self._spill()
        self._lines.append(line)
        self._size += len(line)

    def _ordered_lines(self, *runs: BinaryIO) -> Iterator[bytes]:
        self._lines.sort()
        for run in runs:
            run.seek(0)
        return merge(self._lines, *runs)

    def _spill(self) -> None:
        # 第 n 层包含 2**n 批，逐层合并已占用的段，限制同时打开的文件数。
        level = 0
        with ExitStack() as stack, ExitStack() as pending:
            inputs: list[BinaryIO] = []
            while level in self._runs:
                inputs.append(stack.enter_context(self._runs.pop(level)))
                level += 1
            output = pending.enter_context(TemporaryFile())
            output.writelines(self._ordered_lines(*inputs))
            # 写入成功才将文件交给下一轮归并或外层上下文关闭。
            self._runs[level] = output
            pending.pop_all()
        self._lines.clear()
        self._size = 0

    def add(self, key: str, row: Row) -> None:
        # UTF-8 转十六进制保留字符顺序，制表符比所有十六进制字符小，短前缀排在前面。
        encoded_key = hexlify(key.encode("utf-8", errors="surrogatepass"))
        payload = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
        encoded_row = payload.encode("utf-8", errors="surrogatepass")
        self._add_line(encoded_key + b"\t" + encoded_row + b"\n")

    async def extend(self, rows: Sequence[Row], primary_key: Sequence[str]) -> None:
        """串行提交各批次。整批编码和可能触发的磁盘归并共用一次线程调度。"""
        if not rows:
            return

        def add_batch() -> None:
            for row in rows:
                self.add(row_pk(row, primary_key), row)

        # 取消等待无法停止线程。即使收到多次取消，也要等写入结束后再退出文件上下文。
        worker = asyncio.get_running_loop().run_in_executor(None, add_batch)
        cancellation = None
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError as exc:
                cancellation = exc
        worker.result()
        if cancellation is not None:
            raise cancellation

    def __iter__(self) -> Iterator[tuple[str, Row]]:
        # 创建迭代器时即排好最后一段，让收尾事务只做按序归并和解码。
        lines = self._ordered_lines(*self._runs.values())
        return self._decode_rows(lines)

    @staticmethod
    def _decode_rows(lines: Iterator[bytes]) -> Iterator[tuple[str, Row]]:
        for line in lines:
            encoded_key, payload = line.split(b"\t", 1)
            key = unhexlify(encoded_key).decode("utf-8", errors="surrogatepass")
            yield key, json.loads(payload)
