"""表格文件的解析与导出（动作层：openpyxl、xlrd 只能在这里用，数据层 R1 只许 sqlalchemy 与 pydantic）。

解析照参考 data_channel/datasets/service.py：按文件头魔数判断格式（PK → XLSX，OLE → XLS，其余按文本），
只读第一个工作表；文本依次按 BOM、UTF-8、GB18030 解码，以 [ 或 { 开头按 JSON，否则按 CSV 并嗅探分隔符。
第一个非空行是表头，空单元格的表头记为 col_{序号}；全空的行跳过。单元格统一转成文本（dataset/rows.py）。
"""

import csv
import io
import json
from dataclasses import dataclass
from typing import Any

from dataset.rows import Row, to_text

_OLE_MAGIC = bytes.fromhex("D0CF11E0A1B11AE1")
_SNIFF_CHARS = 65536


class TableParseError(ValueError):
    """文件无法解析，消息是给用户看的中文原文。"""


@dataclass(frozen=True)
class ParsedTable:
    sheet_name: str
    header: list[str]
    rows: list[Row]


def _header_name(value: Any, index: int) -> str:
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = "" if value is None else str(value).strip()
    return text or f"col_{index}"


def _empty(values: Any) -> bool:
    return all(
        value is None or (isinstance(value, str) and value.strip() == "") for value in values
    )


def _table(sheet_name: str, records: list[list[Any]]) -> ParsedTable:
    """records 是逐行的单元格列表；第一个非空行作表头。"""
    header: list[str] | None = None
    rows: list[Row] = []
    for values in records:
        if _empty(values):
            continue
        if header is None:
            header = [_header_name(value, index) for index, value in enumerate(values)]
            continue
        rows.append(
            {
                name: to_text(values[index]) if index < len(values) else None
                for index, name in enumerate(header)
            }
        )
    return ParsedTable(sheet_name=sheet_name, header=header or [], rows=rows)


def _xlsx(data: bytes) -> ParsedTable:
    from openpyxl import load_workbook

    try:
        workbook = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    except Exception as exc:
        raise TableParseError(
            "Excel 工作簿解析失败；文件可能已损坏、已加密，或实际格式不是 XLSX"
            f"（{type(exc).__name__}）"
        ) from exc
    try:
        if not workbook.worksheets:
            raise TableParseError("Excel 工作簿中没有可读取的工作表")
        sheet = workbook.worksheets[0]
        records = [list(values) for values in sheet.iter_rows(values_only=True)]
        return _table(sheet.title or "第一个工作表", records)
    finally:
        workbook.close()


def _xls_cell(book: Any, cell: Any) -> Any:
    import xlrd

    if cell.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
        return None
    if cell.ctype == xlrd.XL_CELL_NUMBER:
        return int(cell.value) if float(cell.value).is_integer() else cell.value
    if cell.ctype == xlrd.XL_CELL_DATE:
        return xlrd.xldate_as_datetime(cell.value, book.datemode)
    if cell.ctype == xlrd.XL_CELL_BOOLEAN:
        return bool(cell.value)
    if cell.ctype == xlrd.XL_CELL_ERROR:
        return xlrd.error_text_from_code.get(cell.value, "#ERROR")
    return cell.value


def _xls(data: bytes) -> ParsedTable:
    import xlrd

    try:
        book = xlrd.open_workbook(file_contents=data)
        if book.nsheets == 0:
            raise TableParseError("Excel 工作簿中没有可读取的工作表")
        sheet = book.sheet_by_index(0)
        records = [
            [_xls_cell(book, sheet.cell(row, col)) for col in range(sheet.ncols)]
            for row in range(sheet.nrows)
        ]
    except TableParseError:
        raise
    except Exception as exc:
        raise TableParseError(
            "旧版 Excel 工作簿解析失败；文件可能已损坏、已加密，或实际格式不是 XLS"
            f"（{type(exc).__name__}）"
        ) from exc
    return _table(sheet.name or "第一个工作表", records)


def _decode(data: bytes) -> str:
    if data.startswith(b"\xef\xbb\xbf"):
        return data.decode("utf-8-sig")
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        return data.decode("utf-16")
    for encoding in ("utf-8", "gb18030"):
        try:
            text = data.decode(encoding)
        except UnicodeDecodeError:
            continue
        if "\x00" not in text:
            return text
    raise TableParseError("CSV 文本编码无法识别；请另存为 UTF-8 CSV，或直接上传 XLSX/XLS 文件")


def _json(text: str) -> ParsedTable:
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise TableParseError(f"JSON 解析失败：{exc}") from exc
    if isinstance(payload, dict):
        payload = payload.get("rows") or payload.get("data") or []
    if not isinstance(payload, list) or not all(isinstance(item, dict) for item in payload):
        raise TableParseError("JSON 解析失败：必须是对象数组，或带 rows 数组的对象")
    header: list[str] = []
    for item in payload:
        for key in item:
            if str(key) not in header:
                header.append(str(key))
    rows = [{name: to_text(item.get(name)) for name in header} for item in payload]
    return ParsedTable(sheet_name="JSON", header=header, rows=rows)


def _csv(text: str) -> ParsedTable:
    try:
        dialect: Any = csv.Sniffer().sniff(text[:_SNIFF_CHARS], delimiters=",\t;|")
    except csv.Error:
        dialect = csv.excel
    reader = csv.reader(io.StringIO(text), dialect)
    try:
        records: list[list[Any]] = [list(values) for values in reader]
    except csv.Error as exc:
        raise TableParseError(f"CSV 解析失败（第 {reader.line_num} 行附近）：{exc}") from exc
    return _table("CSV", records)


def read_table(data: bytes) -> ParsedTable:
    """解析上传的表格文件；CPU 密集，调用方放到线程里执行。"""
    if data[:2] == b"PK":
        return _xlsx(data)
    if data[:8] == _OLE_MAGIC:
        return _xls(data)
    text = _decode(data)
    if text.lstrip().startswith(("[", "{")):
        return _json(text)
    return _csv(text)


def require_header(table: ParsedTable) -> None:
    if not table.header:
        raise TableParseError("表格为空，请至少保留一行列名")
    seen: set[str] = set()
    for name in table.header:
        if name in seen:
            raise TableParseError(f"列名「{name}」重复，请先修改表格表头")
        seen.add(name)


# ------------------------------------------------------------------ 导出


def export_csv(columns: list[str], rows: list[Row]) -> bytes:
    """带 BOM 的 UTF-8 CSV；零行时也写表头（参考零行只输出 BOM，是缺陷）。"""
    sink = io.StringIO()
    writer = csv.writer(sink)
    writer.writerow(columns)
    for row in rows:
        writer.writerow(["" if row.get(name) is None else row.get(name) for name in columns])
    return b"\xef\xbb\xbf" + sink.getvalue().encode("utf-8")


def export_xlsx(columns: list[str], rows: list[Row]) -> bytes:
    from openpyxl import Workbook

    workbook = Workbook(write_only=True)
    sheet = workbook.create_sheet("数据")
    sheet.append(columns)
    for row in rows:
        sheet.append(["" if row.get(name) is None else row.get(name) for name in columns])
    sink = io.BytesIO()
    workbook.save(sink)
    return sink.getvalue()
