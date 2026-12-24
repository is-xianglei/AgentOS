"""流水线字段契约的纯逻辑（docs/data-integration-design.html P6，照参考 lake_gate 与 validation_service）。

契约每项 {source_key, field_key, field_name, field_type, is_primary_key, nullable}：source_key 是流水线原始输出
列名，field_key 是入湖列名。流水线输出的值是 JSON 原生类型（字符串、数字、布尔、对象、数组、空），类型校验
按值判断；人工数据集的契约在 dataset/contract.py，规则不同。报错里的列表照参考用 Python repr。
"""

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from dataset.rows import to_text

FIELD_TYPES = ("string", "integer", "float", "boolean", "timestamp", "json")
TYPE_ALIASES = {
    "int": "integer",
    "bool": "boolean",
    "datetime": "timestamp",
    "date": "timestamp",
    "str": "string",
    "text": "string",
    "number": "float",
    "double": "float",
}
FIELD_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TYPE_LABELS = {
    "string": "文本",
    "integer": "整数",
    "float": "小数",
    "boolean": "布尔",
    "timestamp": "时间",
    "json": "JSON",
}
_BOOLEAN_TEXT = {"true", "false", "yes", "no", "1", "0"}
_DATE_PATTERNS = (
    re.compile(r"\d{4}[-/]\d{1,2}[-/]\d{1,2}"),
    re.compile(r"\d{1,2}[-/]\d{1,2}[-/]\d{4}"),
    re.compile(r"\d{8}$"),
    re.compile(r"\d{4}[-/]\d{2}[-/]\d{2}[T ]\d{2}:\d{2}"),
)
_TYPE_PROBLEMS_SHOWN = 5

type Rows = Sequence[Mapping[str, Any]]


class PipelineContractError(ValueError):
    """契约或数据校验未通过，消息是给用户看的中文原文。"""


def canonical_json_hash(value: Any) -> str:
    """同参考 canonical_json_hash：键排序、紧凑分隔、不可序列化的值转字符串。"""
    text = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def normalize_type(raw: Any) -> str:
    value = str(raw or "").strip().lower()
    value = TYPE_ALIASES.get(value, value)
    return value if value in FIELD_TYPES else "string"


def normalize_definitions(definitions: Sequence[Any] | None) -> list[dict[str, Any]]:
    """照参考 normalize_definitions：补全缺省值、归一类型、主键列强制非空。"""
    result: list[dict[str, Any]] = []
    for item in definitions or []:
        if not isinstance(item, Mapping):
            continue
        source = str(item.get("source_key") or "").strip()
        field = str(item.get("field_key") or "").strip()
        if not source and not field:
            continue
        source = source or field
        field = field or source
        is_key = bool(item.get("is_primary_key"))
        result.append(
            {
                "source_key": source,
                "field_key": field,
                "field_name": str(item.get("field_name") or "").strip() or field,
                "field_type": normalize_type(item.get("field_type")),
                "is_primary_key": is_key,
                "nullable": False if is_key else item.get("nullable", True) is not False,
            }
        )
    return result


def definitions_hash(definitions: Sequence[Any] | None) -> str:
    return canonical_json_hash(normalize_definitions(definitions))


def execution_hash(definition: Mapping[str, Any] | None, source_dataset_id: UUID | None) -> str:
    """执行内容哈希：参考还含 route、spec 两个遗留列，AgentOS 没有（P3）。"""
    return canonical_json_hash(
        {"definition": dict(definition or {}), "source_dataset_id": source_dataset_id}
    )


def primary_keys(definitions: Sequence[Mapping[str, Any]]) -> list[str]:
    return [str(item["field_key"]) for item in definitions if item.get("is_primary_key")]


def validate_contract_structure(definitions: Sequence[Any] | None) -> list[str]:
    """照参考 validate_contract_structure：结构问题逐条列出（PUT、发布、校验共用）。"""
    errors: list[str] = []
    seen_keys: set[str] = set()
    seen_sources: set[str] = set()
    for index, item in enumerate(definitions or [], start=1):
        if not isinstance(item, Mapping):
            errors.append("字段契约项必须是对象")
            continue
        field = str(item.get("field_key") or "").strip()
        source = str(item.get("source_key") or "").strip() or field
        if not field:
            errors.append(f"第 {index} 个字段的字段标识不能为空")
        if not str(item.get("field_name") or "").strip():
            errors.append(f"第 {index} 个字段的字段名称不能为空")
        raw_type = str(item.get("field_type") or "").strip()
        if not raw_type:
            errors.append(f"第 {index} 个字段的字段类型不能为空")
        elif TYPE_ALIASES.get(raw_type.lower(), raw_type.lower()) not in FIELD_TYPES:
            label = field or source or "未命名"
            errors.append(
                f"字段「{label}」的数据类型「{raw_type}」不受支持；可选：{', '.join(FIELD_TYPES)}"
            )
        if field and not FIELD_KEY_RE.match(field):
            errors.append(
                f"字段标识「{field}」不合法：须以字母或下划线开头，仅含字母/数字/下划线（入湖列名约束）"
            )
        if field:
            if field in seen_keys:
                errors.append(f"字段标识「{field}」重复：多个列映射到了同一个入湖列名")
            seen_keys.add(field)
        if source:
            if source in seen_sources:
                errors.append(f"原始列「{source}」重复定义：同一输出列不能映射为多个入湖字段")
            seen_sources.add(source)
    return errors


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _is_timestamp(text: str) -> bool:
    return any(pattern.match(text) for pattern in _DATE_PATTERNS)


def value_type_ok(value: Any, field_type: str) -> bool:
    """照参考 _cell_type_ok：空值放行，只校验不转换。"""
    if _blank(value) or field_type == "string":
        return True
    if field_type == "json":
        if isinstance(value, (dict, list)):
            return True
        if not isinstance(value, str):
            return False
        try:
            json.loads(value)
        except ValueError:
            return False
        return True
    if isinstance(value, (dict, list)):
        return False
    if field_type in {"integer", "float"}:
        if isinstance(value, bool):
            return False
        text = str(value).strip().replace(",", "")
        try:
            int(text) if field_type == "integer" else float(text)
        except ValueError:
            return False
        return True
    if field_type == "boolean":
        return isinstance(value, bool) or str(value).strip().lower() in _BOOLEAN_TEXT
    if field_type == "timestamp":
        return _is_timestamp(str(value).strip())
    return True


def output_columns(rows: Rows, limit: int = 50) -> list[str]:
    """前 limit 行出现过的列，按出现顺序去重。"""
    columns: dict[str, None] = {}
    for row in rows[:limit]:
        for key in row:
            columns.setdefault(str(key), None)
    return list(columns)


# ------------------------------------------------------------------ 试运行结果校验（validate-definitions）


def _issue(field_key: str, message: str, severity: str = "error") -> dict[str, str]:
    return {"field_key": field_key, "severity": severity, "message": message}


def validate_preview(
    definitions: Sequence[Any],
    rows: Rows,
    *,
    truncated: bool,
    is_sql: bool,
) -> list[dict[str, str]]:
    """SQL 使用源端限量的预览样本，其他引擎要求暂存完整输出。"""
    issues: list[dict[str, str]] = []
    if truncated and not is_sql:
        issues.append(
            _issue("", f"试运行输出超过暂存上限，本次仅有 {len(rows):,} 行，无法完成全量发布校验")
        )
    issues.extend(_issue("", message) for message in validate_contract_structure(definitions))
    normalized = normalize_definitions(definitions)
    columns = output_columns(rows, limit=len(rows))
    present = set(columns)
    # 数据库取数的任务继承发布契约，必须覆盖查询的全部输出列。
    if is_sql:
        if not rows:
            issues.append(_issue("", "SQL 试运行结果为空，请调整查询并重新执行预览"))
            return issues
        if not normalized:
            issues.append(_issue("", "数据库流水线发布前必须定义至少一个输出字段"))
        else:
            sources = {item["source_key"] for item in normalized}
            missing = [column for column in columns if column not in sources]
            if missing:
                issues.append(_issue("", f"字段契约缺少查询输出列：{'、'.join(missing[:20])}"))
    scope = "试运行样本" if is_sql and truncated else "试运行结果"
    for item in normalized:
        field, source = item["field_key"], item["source_key"]
        if source not in present:
            issues.append(_issue(field, f"原始列「{source}」在流水线输出中不存在"))
            continue
        invalid = [
            index
            for index, row in enumerate(rows, start=1)
            if not value_type_ok(row.get(source), item["field_type"])
        ]
        if invalid:
            issues.append(
                _issue(
                    field,
                    f"字段类型声明为「{item['field_type']}」，但第 {invalid[:5]} 行无法按该类型解析",
                )
            )
    keys = [item for item in normalized if item["is_primary_key"] and item["source_key"] in present]
    if keys:
        issues.extend(_primary_key_issues(keys, rows))
    for item in normalized:
        if item["is_primary_key"] or item["nullable"] or item["source_key"] not in present:
            continue
        empty = sum(1 for row in rows if _blank(row.get(item["source_key"])))
        if empty:
            issues.append(
                _issue(
                    item["field_key"],
                    f"列「{item['field_key']}」不允许为空，但{scope}中存在 {empty} 个空值",
                )
            )
    return issues


def _primary_key_issues(keys: Sequence[Mapping[str, Any]], rows: Rows) -> list[dict[str, str]]:
    seen: dict[tuple[str, ...], int] = {}
    labels = "、".join(str(item["field_key"]) for item in keys)
    for index, row in enumerate(rows, start=1):
        for item in keys:
            if _blank(row.get(item["source_key"])):
                return [
                    _issue(
                        str(item["field_key"]),
                        f"主键列「{item['field_key']}」第 {index} 行为空，主键值不能为空",
                    )
                ]
        identity = tuple((to_text(row.get(item["source_key"])) or "").strip() for item in keys)
        if identity in seen:
            return [
                _issue(
                    str(keys[0]["field_key"]),
                    f"主键组合「{labels}」第 {seen[identity]} 行与第 {index} 行重复"
                    f"（本次校验共 {len(rows)} 行）",
                )
            ]
        seen[identity] = index
    return []


# ------------------------------------------------------------------ 入湖预检（dry-run gate）


def apply_contract(
    dataset_name: str, definitions: Sequence[Mapping[str, Any]], rows: Rows
) -> list[dict[str, Any]]:
    """预览时校验完整契约，正式任务另按入库策略处理重复行。"""
    result = map_contract_rows(dataset_name, definitions, rows)
    keys = primary_keys(normalize_definitions(definitions))
    if keys:
        check_primary_key(dataset_name, keys, result)
    return result


def map_contract_rows(
    dataset_name: str, definitions: Sequence[Mapping[str, Any]], rows: Rows
) -> list[dict[str, Any]]:
    """照参考 apply_column_contract：按契约改名重排，非空与类型硬校验，契约外的列直接失败。"""
    if not rows:
        return []
    normalized = normalize_definitions(definitions)
    sources = {item["source_key"] for item in normalized}
    targets = {item["field_key"] for item in normalized}
    present = output_columns(rows, limit=len(rows))
    collided = sorted(
        item["field_key"]
        for item in normalized
        if item["field_key"] != item["source_key"]
        and item["field_key"] in present
        and item["field_key"] not in sources
    )
    if collided:
        raise PipelineContractError(
            f"数据集「{dataset_name}」应用字段契约改名后出现列名冲突：{collided}。"
            "改名目标列与实际输出中的既有列同名会导致数据互相覆盖，请调整字段标识或流水线输出。"
        )
    undeclared = [column for column in present if column not in sources and column not in targets]
    if undeclared:
        raise PipelineContractError(
            f"数据集「{dataset_name}」的流水线输出出现未声明字段 {undeclared[:20]}。"
            "已发布数据契约不允许额外列静默入湖；请停用当前版本，新建流水线完成试跑、字段契约校验与发布，"
            "验证稳定后再归档旧版本。"
        )
    result = [
        {item["field_key"]: row.get(item["source_key"]) for item in normalized} for row in rows
    ]
    for index, row in enumerate(result, start=1):
        for item in normalized:
            if not item["nullable"] and _blank(row.get(item["field_key"])):
                raise PipelineContractError(
                    f"数据集「{dataset_name}」第 {index} 行的非空列「{item['field_key']}」为空，"
                    "但流水线契约声明该列不允许为空。请在未发布草稿中过滤/补全该列或放宽空值约束；"
                    "若当前版本已发布，请停用旧版本并新建替代流水线。"
                )
    problems: list[str] = []
    for row in result:
        for item in normalized:
            value = row.get(item["field_key"])
            if not value_type_ok(value, item["field_type"]):
                problems.append(
                    f"列「{item['field_key']}」的值「{value}」不符合声明类型 {item['field_type']}"
                    f"（{TYPE_LABELS[item['field_type']]}）"
                )
            if len(problems) >= _TYPE_PROBLEMS_SHOWN:
                break
        if len(problems) >= _TYPE_PROBLEMS_SHOWN:
            break
    if problems:
        raise PipelineContractError(
            f"数据集「{dataset_name}」类型校验未通过：{'；'.join(problems)}。请修正后再保存"
        )
    return result


def check_primary_key(dataset_name: str, keys: Sequence[str], rows: Rows) -> None:
    """本次输出的主键非空、唯一（照参考 LakeGateStream.finish）。"""
    scope = "本次输出"
    seen: dict[tuple[str, ...], int] = {}
    for index, row in enumerate(rows, start=1):
        for key in keys:
            if _blank(row.get(key)):
                raise PipelineContractError(
                    f"数据集「{dataset_name}」{scope}第 {index} 行的主键列「{key}」为空。"
                    "主键值必须非空，否则该行无法获得稳定身份。请在流水线中过滤或补全该列。"
                )
        identity = tuple((to_text(row.get(key)) or "").strip() for key in keys)
        if identity in seen:
            raise PipelineContractError(
                f"数据集「{dataset_name}」{scope}第 {seen[identity]} 行与第 {index} 行主键重复"
                f"（{dict(zip(keys, identity, strict=True))}）。同一主键值代表同一业务对象，"
                f"{scope}内不允许重复；若源端确有重复，请在流水线中先去重（保留最新）。"
            )
        seen[identity] = index


def normalize_rows(result: Any, limit: int) -> list[dict[str, Any]]:
    """照参考 normalize_rows：None→[]、dict→一行、非 dict 元素包成 {"value": x}，超过上限即失败。"""
    if result is None:
        return []
    if isinstance(result, Mapping):
        return [dict(result)]
    if isinstance(result, list):
        if len(result) > limit:
            raise PipelineContractError(
                f"脚本单次输出超过平台安全上限：上限 {limit} 行，实际 {len(result)} 行。"
                "本次运行已失败且不会截断入湖；请在脚本中分页/分批输出。"
            )
        return [
            {str(key): value for key, value in item.items()}
            if isinstance(item, Mapping)
            else {"value": item}
            for item in result
        ]
    return [{"value": result}]
