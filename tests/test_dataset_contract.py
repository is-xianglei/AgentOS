"""人工数据集字段契约与表格解析的纯逻辑测试（docs/data-integration-design.html「字段契约」）。"""

import io

import pytest

from dataset.contract import (
    ContractError,
    RekeyForbidden,
    apply_edits,
    build_columns,
    cell_type_ok,
    check_types,
    infer_import_columns,
    normalize_upload,
    with_primary_key,
)
from dataset.files.actions import (
    TableParseError,
    export_csv,
    export_xlsx,
    read_table,
    require_header,
)


def _columns(origin: str = "upload") -> list[dict]:
    _, columns, _ = build_columns(
        "设备台账",
        [
            {"name": "device_id", "source_key": "设备编号", "display_name": "", "type": "string"},
            {
                "name": "temperature",
                "source_key": "温度",
                "display_name": "温度",
                "type": "integer",
            },
            {"name": "remark", "source_key": "备注", "type": "string", "nullable": True},
        ],
        "device_id",
        origin=origin,
    )
    return columns


def test_build_columns_normalizes_contract() -> None:
    name, columns, primary_key = build_columns(
        "  设备台账 ",
        [
            {"name": "device_id", "source_key": "设备编号", "type": "STRING", "nullable": True},
            {"name": "  ", "source_key": "空白"},
            {"name": "temp", "source_key": "温度", "display_name": "温度", "type": "float"},
        ],
        "device_id",
        origin="upload",
    )
    assert name == "设备台账" and primary_key == ("device_id",)
    assert columns[0] == {
        "name": "device_id",
        "display_name": "设备编号",
        "source_key": "设备编号",
        "type": "string",
        "nullable": False,
        "is_primary_key": True,
    }
    assert [item["name"] for item in columns] == ["device_id", "temp"]
    _, manual, _ = build_columns("空表", [{"name": "code"}], "", origin="manual")
    assert manual[0]["display_name"] == "code" and manual[0]["source_key"] == "code"


@pytest.mark.parametrize(
    ("name", "columns", "primary_key", "origin", "message"),
    [
        ("", [{"name": "a"}], "", "manual", "表格名称不能为空"),
        ("x" * 201, [{"name": "a"}], "", "manual", "表格名称过长（最多 200 字）"),
        (
            "t",
            [{"name": "a", "source_key": "A"}, {"name": "b"}],
            "",
            "upload",
            "字段契约中的原始表头必须为每一列完整提供",
        ),
        (
            "t",
            [{"name": "Device"}],
            "",
            "manual",
            "字段标识「Device」不合法：必须以小写字母开头，且只能包含小写字母、数字和下划线",
        ),
        ("t", [{"name": "a"}, {"name": "a"}], "", "manual", "字段标识「a」重复，请修改后重试"),
        (
            "t",
            [{"name": "a", "source_key": "A"}],
            "",
            "manual",
            "空表字段的原始表头必须与字段标识一致",
        ),
        (
            "t",
            [{"name": "a", "source_key": "X"}, {"name": "b", "source_key": "X"}],
            "",
            "upload",
            "原始表头「X」重复，请修改源文件后重试",
        ),
        (
            "t",
            [{"name": "a", "type": "int"}],
            "",
            "manual",
            "列「a」的数据类型「int」不受支持；可选类型：string, integer, float, boolean, timestamp, json",
        ),
        ("t", [{"name": " "}], "", "manual", "至少需要定义一列（空白列名会被忽略）"),
        ("t", [{"name": "a"}], "a,b", "manual", "主键列 ['b'] 不在列定义中"),
    ],
)
def test_build_columns_rejects(name, columns, primary_key, origin, message) -> None:
    with pytest.raises(ContractError) as error:
        build_columns(name, columns, primary_key, origin=origin)
    assert str(error.value) == message


@pytest.mark.parametrize(
    ("value", "field_type", "ok"),
    [
        (None, "integer", True),
        ("  ", "integer", True),
        ("1,000", "integer", True),
        ("1.0", "integer", False),
        ("2.5", "float", True),
        ("abc", "float", False),
        ("YES", "boolean", True),
        ("是", "boolean", False),
        ("2026-12-02", "timestamp", True),
        ("12/02/2026", "timestamp", True),
        ("20261202", "timestamp", True),
        ("2026-12-02T08:30", "timestamp", True),
        ("next week", "timestamp", False),
        ('{"a": 1}', "json", True),
        ("{a}", "json", False),
        ("anything", "string", True),
    ],
)
def test_cell_type_ok(value, field_type, ok) -> None:
    assert cell_type_ok(value, field_type) is ok


def test_check_types_lists_at_most_five_problems() -> None:
    columns = [{"name": "n", "type": "integer"}]
    with pytest.raises(ContractError) as error:
        check_types("台账", columns, [{"n": f"x{index}"} for index in range(8)])
    message = str(error.value)
    assert message.startswith(
        "数据集「台账」类型校验未通过：列「n」的值「x0」不符合声明类型 integer（整数）"
    )
    assert message.count("不符合声明类型") == 5 and message.endswith("。请修正后再保存")


def test_normalize_upload_matches_headers() -> None:
    columns = _columns()
    rows = [{"设备编号": "D1", "温度": "90", "备注": None}]
    normalized = normalize_upload(
        "台账",
        columns,
        ("device_id",),
        ["设备编号", "温度", "备注"],
        rows,
        scope="上传数据",
        allow_field_keys=False,
    )
    assert normalized == [{"device_id": "D1", "temperature": "90", "remark": None}]
    by_keys = normalize_upload(
        "台账",
        columns,
        ("device_id",),
        ["device_id", "temperature", "remark"],
        [{"device_id": "D2", "temperature": "1", "remark": "x"}],
        scope="上传的新版本",
        allow_field_keys=True,
    )
    assert by_keys[0]["device_id"] == "D2"
    with pytest.raises(ContractError) as error:
        normalize_upload(
            "台账",
            columns,
            ("device_id",),
            ["温度", "设备编号", "备注"],
            rows,
            scope="上传的新版本",
            allow_field_keys=True,
        )
    assert str(error.value) == (
        "上传的新版本列结构与字段契约不一致（文件：['温度', '设备编号', '备注']；"
        "允许：原始表头 ['设备编号', '温度', '备注'] 或字段标识 ['device_id', 'temperature', 'remark']）。"
        "不允许混用、新增、缺失或调整字段顺序"
    )


def test_normalize_upload_validates_primary_key_and_types() -> None:
    columns = _columns()
    header = ["设备编号", "温度", "备注"]
    duplicate = [{"设备编号": "D1", "温度": "1"}, {"设备编号": "D1", "温度": "2"}]
    with pytest.raises(ContractError, match="第 1 行与第 2 行主键重复（{'device_id': 'D1'}）"):
        normalize_upload(
            "台账",
            columns,
            ("device_id",),
            header,
            duplicate,
            scope="上传数据",
            allow_field_keys=False,
        )
    with pytest.raises(ContractError, match="第 1 行的主键列「device_id」为空"):
        normalize_upload(
            "台账",
            columns,
            ("device_id",),
            header,
            [{"温度": "1"}],
            scope="上传数据",
            allow_field_keys=False,
        )
    with pytest.raises(ContractError, match="不符合声明类型 integer"):
        normalize_upload(
            "台账",
            columns,
            ("device_id",),
            header,
            [{"设备编号": "D1", "温度": "热"}],
            scope="上传数据",
            allow_field_keys=False,
        )


def _rows() -> list[dict]:
    return [
        {"device_id": "D1", "temperature": "90", "remark": None},
        {"device_id": "D2", "temperature": "60", "remark": "备用"},
    ]


def test_apply_edits_updates_deletes_and_inserts() -> None:
    result = apply_edits(
        "台账",
        _columns(),
        ("device_id",),
        _rows(),
        {
            "updates": [{"key": {"device_id": "D1"}, "values": {"temperature": 95}}],
            "deletes": [{"key": {"device_id": "D2"}}],
            "inserts": [{"values": {"device_id": "D3", "temperature": "70"}}],
        },
        mapped_object_count=0,
    )
    assert result.rows == [
        {"device_id": "D1", "temperature": "95", "remark": None},
        {"device_id": "D3", "temperature": "70", "remark": None},
    ]
    assert (result.updated, result.inserted, result.deleted) == (1, 1, 1)


@pytest.mark.parametrize(
    ("edits", "primary_key", "mapped", "message"),
    [
        (
            {"updates": [{"key": {"device_id": "D1"}, "values": {"temperature": "1"}}]},
            (),
            0,
            "修改/删除行需要先声明主键契约（用于定位行并保证身份稳定）；未声明主键时仅支持新增行",
        ),
        (
            {"updates": [{"key": {"device_id": "D1"}, "values": {"color": "red"}}]},
            ("device_id",),
            0,
            "修改的行包含不存在的列 ['color']（在线编辑不支持加列，请通过上传新版本调整列结构）",
        ),
        (
            {"deletes": [{"key": {}}]},
            ("device_id",),
            0,
            "删除缺少主键列 ['device_id'] 的定位值",
        ),
        (
            {"updates": [{"key": {"device_id": "D9"}, "values": {"temperature": "1"}}]},
            ("device_id",),
            0,
            "修改未找到主键为 {'device_id': 'D9'} 的行（可能已被删除，请刷新）",
        ),
        (
            {"updates": [{"key": {"device_id": "D1"}, "values": {"device_id": "D8"}}]},
            ("device_id",),
            0,
            "主键列 ['device_id'] 不允许修改；如业务身份发生变化，请新增一行并删除原行",
        ),
        (
            {"inserts": [{"values": {"temperature": "1"}}]},
            ("device_id",),
            0,
            "第 3 行的非空列「device_id」不能为空，请补全后再保存",
        ),
        (
            {"inserts": [{"values": {"device_id": "D1", "temperature": "1"}}]},
            ("device_id",),
            0,
            "数据集「台账」编辑后的数据第 1 行与第 3 行主键重复（{'device_id': 'D1'}）",
        ),
    ],
)
def test_apply_edits_rejects(edits, primary_key, mapped, message) -> None:
    with pytest.raises(ContractError) as error:
        apply_edits("台账", _columns(), primary_key, _rows(), edits, mapped_object_count=mapped)
    assert str(error.value).startswith(message)


def test_apply_edits_forbids_rekey_when_mapped() -> None:
    with pytest.raises(RekeyForbidden) as error:
        apply_edits(
            "台账",
            _columns(),
            ("device_id",),
            _rows(),
            {"updates": [{"key": {"device_id": "D1"}, "values": {"device_id": "D8"}}]},
            mapped_object_count=2,
        )
    assert "该数据集已被 2 条本体映射绑定，不能直接修改主键列 ['device_id']" in str(error.value)


def test_with_primary_key_marks_columns() -> None:
    columns = with_primary_key(_columns(), ("remark",))
    by_name = {item["name"]: item for item in columns}
    assert by_name["remark"]["is_primary_key"] and by_name["remark"]["nullable"] is False
    # 旧主键列的非空约束不恢复（同参考）。
    assert (
        by_name["device_id"]["is_primary_key"] is False
        and by_name["device_id"]["nullable"] is False
    )


def test_infer_import_columns_downgrades() -> None:
    rows = [
        {"a": "1", "b": "1", "c": "2026-01-01", "d": "true", "e": "1", "f": None},
        {"a": "2", "b": "1.5", "c": "2026-01-02", "d": "0", "e": "x", "f": None},
    ]
    assert infer_import_columns(["a", "b", "c", "d", "e", "f"], rows) == [
        {"name": "a", "type": "integer"},
        {"name": "b", "type": "float"},
        {"name": "c", "type": "timestamp"},
        {"name": "d", "type": "boolean"},
        {"name": "e", "type": "string"},
        {"name": "f", "type": "string"},
    ]


# ------------------------------------------------------------------ 表格解析与导出


def test_read_table_csv_variants() -> None:
    table = read_table("﻿设备编号,温度\nD1,90\n,\nD2,\n".encode())
    assert table.sheet_name == "CSV" and table.header == ["设备编号", "温度"]
    assert table.rows == [{"设备编号": "D1", "温度": "90"}, {"设备编号": "D2", "温度": None}]
    semicolon = read_table("编号;名称\n1;泵\n".encode("gb18030"))
    assert semicolon.header == ["编号", "名称"] and semicolon.rows == [{"编号": "1", "名称": "泵"}]
    blank_header = read_table(b"a,,c\n1,2,3\n")
    assert blank_header.header == ["a", "col_1", "c"]


def test_read_table_json_and_xlsx() -> None:
    table = read_table(b'[{"id": 1, "tags": ["x"]}, {"id": 2}]')
    assert table.header == ["id", "tags"] and table.rows[0] == {"id": "1", "tags": '["x"]'}
    from openpyxl import Workbook

    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "台账"
    sheet.append([None])
    sheet.append(["编号", "数量"])
    sheet.append(["A1", 3.0])
    sink = io.BytesIO()
    workbook.save(sink)
    parsed = read_table(sink.getvalue())
    assert parsed.sheet_name == "台账" and parsed.rows == [{"编号": "A1", "数量": "3"}]


def test_read_table_errors() -> None:
    with pytest.raises(TableParseError, match="Excel 工作簿解析失败"):
        read_table(b"PK\x03\x04broken")
    with pytest.raises(TableParseError, match="JSON 解析失败"):
        read_table(b"[1, 2]")
    with pytest.raises(TableParseError, match="列名「a」重复，请先修改表格表头"):
        require_header(read_table(b"a,a\n1,2\n"))
    with pytest.raises(TableParseError, match="表格为空，请至少保留一行列名"):
        require_header(read_table(b"\n\n"))


def test_export_files() -> None:
    assert export_csv(["a", "b"], []) == b"\xef\xbb\xbfa,b\r\n"
    assert export_csv(["a"], [{"a": None}, {"a": "x"}]) == b'\xef\xbb\xbfa\r\n""\r\nx\r\n'
    content = export_xlsx(["a", "b"], [{"a": "1", "b": None}])
    from openpyxl import load_workbook

    sheet = load_workbook(io.BytesIO(content)).worksheets[0]
    assert sheet.title == "数据"
    assert [[cell.value for cell in row] for row in sheet.iter_rows()] == [["a", "b"], ["1", None]]
