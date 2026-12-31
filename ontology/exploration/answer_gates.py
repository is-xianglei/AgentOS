"""按问题指定的画布字段复核已确认的业务约束，只判断可直接核对的答案。"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any

from pydantic import ValidationError

from ontology.exploration import canvas as canvas_ops
from ontology.snapshot import PROPERTY_NAME_PATTERN

_OPERATORS = {
    ">=": (
        "大于等于", "不小于", "不少于", "不低于", "不得低于", "不得少于",
        "至少", "达到", "满", "下限", ">=", "≥", "以上",
    ),
    "<=": (
        "小于等于", "不大于", "不超过", "未超过", "不得超过", "不高于", "不得高于", "至多", "最多",
        "上限", "<=", "≤", "以下", "以内", "内",
    ),
    ">": ("大于", "超过", "高于", "多于", ">"),
    "<": ("小于", "低于", "少于", "不足", "未满", "不满", "未达到", "不到", "<"),
    "=": ("等于", "==", "="),
    "!=": ("不等于", "≠", "!=", "<>"),
}
_OPERATOR = {word: op for op, words in _OPERATORS.items() for word in words}
_SUFFIX = {"以上", "以下", "以内", "内"}
_PREFIX = "|".join(word for word in sorted(_OPERATOR, key=len, reverse=True) if word not in _SUFFIX)
_QUESTION_DIRECTION = re.compile(rf"(?:{_PREFIX})(?=\s*(?:多少|几))|上限|下限")
_MEASURE = re.compile(
    rf"(?:(?P<prefix>{_PREFIX})\s*)?(?:(?P<currency>人民币|[¥￥])\s*)?"
    r"(?<![\d._-])(?P<number>(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)"
    r"\s*(?P<scale>亿|万|千(?!克|米))?\s*"
    r"(?P<unit>美元|欧元|港元|日元|英镑|人民币|元|USD|CNY|RMB|EUR"
    r"|个工作日|工作日|自然日|天|日|小时|分钟|秒|个月|周|月|年"
    r"|件|笔|次|单|人|个|份|台|套|箱|公斤|千克|克|斤|吨|千米|米|kg|%|％|分)?"
    r"\s*(?:及?(?P<suffix>以上|以下|以内|内))?"
)
_SCALE = {"亿": 100_000_000, "万": 10_000, "千": 1000}
_SECONDS = {"自然日": 86400, "天": 86400, "日": 86400, "小时": 3600, "分钟": 60, "秒": 1}
_UNITS = {
    "个工作日": "工作日", "％": "%", "人民币": "元", "RMB": "元", "CNY": "元",
    "USD": "美元", "EUR": "欧元", "千克": "公斤", "kg": "公斤",
}
_LIMIT_QUESTION = re.compile(
    r"阈值|门槛|上限|下限|限额|时限|期限|多久|(?:多少|几)(?:元|万|件|笔|次|单|天|小时|分钟|秒)"
    r"|(?:金额|数量|次数|时长).{0,8}多少"
)
_MONEY = re.compile(r"金额|限额|价款|费用|成本|单价|税额|折扣额|元")
_JOIN = re.compile(
    r"(?P<all>并且|且|同时(?!满足)|&&|(?<![a-z_])and(?![a-z_]))"
    r"|(?P<any>或者|或|\|\||(?<![a-z_])or(?![a-z_]))",
    re.IGNORECASE,
)
_NEGATED = re.compile(r"并非|不是|除非|除外|不满足|不适用|[非!]\s*[(（]|\bNOT\b", re.IGNORECASE)
_EXEMPT = re.compile(
    r"不审批|(?:无需|无须|不需要?|不用|不必|免于?|不触发|不进行|不应当?|禁止)"
    r"\s*[\u4e00-\u9fff]{0,8}审批"
)
_RANGE = re.compile(
    r"(?<![\d.-])\d+(?:\.\d+)?\s*(?:[千万亿元件笔天人]|小时|分钟)*\s*"
    r"(?:到|至|[-~～—])\s*\d+(?:\.\d+)?(?![\d.-])"
)
_BOUND = re.compile(r"[(（](不?含)[)）]\s*(?:到|至|[-~～—])\s*")
_CHAIN = re.compile(r"([≤≥]|[<>]=?)\s*([\w.]+)")
_REVERSE = {"<": ">", "<=": ">=", ">": "<", ">=": "<="}
_BOUNDARY_GAP = "请明确范围两端的数值、单位和比较边界，分别写明是否包含端点"
_LOGIC_GAP = "请明确条件间的「且」或「或」关系，混用时请按用户确认的分组拆解核对"
_FIELD_GAP = "名称对应多个字段，请核对所属对象或行为，并用「元素名.字段技术名」标明条件"
_APPROVAL_GAP = "请核实满足条件时应审批还是免审批，并在同一条规则中写明"
_UNVERIFIED = "缺少可直接核对的字段证据，请结合业务语义复核决定与画布是否一致"


@dataclass(frozen=True)
class _Measure:
    value: Decimal
    unit: str
    operator: str | None
    subject: str


@dataclass(frozen=True)
class _Conditions:
    measures: tuple[_Measure, ...]
    logic: str
    exempt: bool | None

    def covered_by(self, observed: _Conditions) -> bool:
        """平列条件允许调序，同一个阈值不可重复充抵多个字段。"""
        remaining = list(observed.measures)
        for item in sorted(self.measures, key=lambda m: not m.subject):
            for other in remaining:
                if item.subject and item.subject != other.subject:
                    continue
                if item.operator and item.operator != other.operator:
                    continue
                if item.value == other.value and item.unit == other.unit:
                    remaining.remove(other)
                    break
            else:
                return False
        return True


def _expand_range(text: str, left: re.Match[str], right: re.Match[str]) -> str:
    """把明确标注两端的区间改写成两个比较，不推断省略的开闭边界。"""
    middle = text[left.end():right.start()].strip()
    start, tail = text[:left.start()], text[right.end():]
    chain = _CHAIN.fullmatch(middle)
    if chain and not left["prefix"]:
        lower = _OPERATOR[chain[1]]
        upper = _OPERATOR.get(right["prefix"], "")
        if upper.startswith(lower[0]):
            field = chain[2]
            return f"{start}{field}{_REVERSE[lower]}{left[0]}且{field}{right[0]}{tail}"
    first = _BOUND.fullmatch(middle)
    last = re.match(r"[(（](不?含)[)）]", tail)
    if first and last and not left["prefix"] and not right["prefix"]:
        low = ">=" if first[1] == "含" else ">"
        high = "<=" if last[1] == "含" else "<"
        return f"{start}{low}{left[0]}且{high}{right[0]}{tail[last.end():]}"
    return text


def _field_names(
    canvas: Mapping[str, Any], item: Mapping[str, Any], *, input_notes: bool = False,
) -> dict[str, str | None]:
    """字段归属以元素限定名为准。规则中的同名字段必须明确所属对象或行为。"""
    target = item.get("applies_to")
    scope = next((b for b in canvas["behaviors"] if b["name"] == target), item)
    owner = scope.get("object") or target or item.get("name")
    obj = next((o for o in canvas["objects"] if o["name"] == owner), item)
    names: dict[str, str | None] = {}
    groups = ((owner, obj.get("attributes", [])), (scope.get("name"), scope.get("inputs", [])))
    for entity, attrs in groups:
        for attr in attrs:
            label, name = attr["display_name"], attr["name"]
            qualified = f"{entity}.{name}"
            names[qualified] = qualified
            # 输入字段自身的备注有明确归属，未加限定的名称在行为输入中解析。
            if input_notes and entity == owner:
                continue
            for alias in (label, name):
                if names.setdefault(alias, qualified) != qualified:
                    names[alias] = None
    return dict(sorted(names.items(), key=lambda pair: -len(pair[0])))


def _subject(prefix: str, names: Mapping[str, str | None]) -> str | None:
    """先匹配完整显示名或技术名，避免 amount 命中 tax_amount 或别的对象的限定名。"""
    prefix = prefix.strip().rstrip("在为是：: ")
    for label, field in names.items():
        if not prefix.endswith(label):
            continue
        before = prefix[:-len(label)]
        if not before or not re.search(r"[A-Za-z0-9_.]$", before):
            return field
    # 规则可引用尚未入模的业务名称。保留字面名称，不能用另一个字段的数字作证。
    return re.sub(r"^(?:如果|当|若|每单|确认|必须|须)", "", prefix).strip("（( ")


def _range_gap(measures: Sequence[_Measure]) -> str | None:
    """同一字段的所有且条件取最严格上下界，其他字段和排列顺序不能掩盖空区间。"""
    groups: dict[str, list[_Measure]] = {}
    for item in measures:
        if item.subject:
            groups.setdefault(item.subject, []).append(item)
    for group in groups.values():
        lows = [m for m in group if m.operator in {">", ">="}]
        highs = [m for m in group if m.operator in {"<", "<="}]
        if not lows or not highs:
            continue
        low = max(lows, key=lambda m: (m.value, m.operator == ">"))
        high = min(highs, key=lambda m: (m.value, m.operator == "<="))
        if any(m.unit != low.unit for m in lows + highs) or low.value > high.value:
            return _BOUNDARY_GAP
        if low.value == high.value and (low.operator == ">" or high.operator == "<"):
            return _BOUNDARY_GAP
    return None


def _conditions(
    text: str, names: Mapping[str, str | None], default_unit: str, default_field: str | None,
) -> _Conditions | str:
    """只合并同一条陈述里的平列数值条件。无法判明分组时给出补齐提示。"""
    matches = list(_MEASURE.finditer(text))
    if _RANGE.search(text):
        return _BOUNDARY_GAP
    if len(matches) == 2:
        expanded = _expand_range(text, *matches)
        if expanded != text:
            text = expanded
            matches = list(_MEASURE.finditer(text))
    measures: list[_Measure] = []
    joins: set[str] = set()
    end = 0
    for match in matches:
        prefix = text[end:match.start()].strip()
        operator = _OPERATOR.get(match["prefix"] or match["suffix"])
        unit = match["unit"] or ("元" if match["currency"] else "")
        if not (operator or unit or match["scale"] or match[0].strip() == text):
            continue
        if match["suffix"] and operator != _OPERATOR[match["suffix"]]:
            return _BOUNDARY_GAP
        marker = re.match(r"[(（](不?含)[)）]", text[match.end():])
        if marker and (marker[1] == "含") != (operator in {">=", "<="}):
            return _BOUNDARY_GAP
        links = list(_JOIN.finditer(prefix))
        if measures:
            if len(links) != 1:
                return _LOGIC_GAP
            joins.add("且" if links[0]["all"] else "或")
            prefix = prefix[links[0].end():].strip()
        elif links:
            return "请单独明确非数值条件及其与阈值的关系"
        subject = _subject(prefix, names)
        if not measures and subject == "":
            subject = default_field
        if subject is None:
            return _FIELD_GAP
        if not unit:
            if _MONEY.search(subject + prefix):
                unit = "元"
            elif subject == default_field or not subject:
                unit = default_unit
        value = Decimal(match["number"].replace(",", "")) * _SCALE.get(match["scale"], 1)
        if unit in _SECONDS:
            value *= _SECONDS[unit]
            unit = "秒"
        else:
            unit = _UNITS.get(unit, unit)
        if measures and not prefix and measures[-1].unit == unit:
            subject = measures[-1].subject
        measures.append(_Measure(value, unit, operator, subject))
        end = match.end()

    if measures and _NEGATED.search(text):
        return "请核对否定或例外条件的作用范围，改写成明确的比较符和审批结果"
    if measures and _JOIN.search(text[end:]):
        return "请单独明确非数值条件及其与阈值的关系"
    if len(joins) > 1:
        return _LOGIC_GAP
    if "且" in joins and (gap := _range_gap(measures)):
        return gap
    # “否则”后的动作属于条件未满足时的分支，不能反转主句的审批要求。
    main = text.partition("否则")[0]
    exempt = bool(_EXEMPT.search(main)) if "审批" in main else None
    if not exempt and re.search(r"[不未免无]\s*[\u4e00-\u9fff]{0,8}审批", main):
        return _APPROVAL_GAP
    return _Conditions(tuple(measures), next(iter(joins), ""), exempt)


def _threshold_gap(
    canvas: Mapping[str, Any],
    item: Mapping[str, Any],
    question: str,
    answer: str,
    evidence: Sequence[str],
    field: str = "",
    *,
    include_rules: bool = False,
) -> str | None:
    limit_question = _LIMIT_QUESTION.search(question)
    if not limit_question and not _BOUND.search(answer):
        has_range = _RANGE.search(answer) and re.search(r"金额|数量|[千万亿元件笔天人]|小时|分钟", answer)
        if not has_range and not any(m["prefix"] or m["suffix"] for m in _MEASURE.finditer(answer)):
            if any(answer == text.strip().rstrip("。") for text in evidence):
                return None
            return _UNVERIFIED
    names = _field_names(canvas, item, input_notes=bool(field and "inputs" in item))
    # 单条件或明确的区间可沿用题中的唯一字段，不从多字段问题猜测绑定顺序。
    target = f"{item['name']}.{field}" if field and item else field
    implicit: str | None = target
    interval = re.search(r"(?:在|的)?(?:哪个|什么|哪一)?(?:区间|范围)", question)
    if not field and (interval or not _JOIN.search(answer)) and not _JOIN.search(question):
        prefix = question[:interval.start()] if interval else re.split(
            r"达到|阈值|门槛|上限|下限|多少", question, maxsplit=1,
        )[0]
        subject = _subject(prefix, names)
        if subject in names.values() and not re.search(r"[、，,和与及]", prefix):
            implicit = subject
    default_unit = "元" if _MONEY.search(question + field + answer) else ""
    expected = _conditions(answer, names, default_unit, implicit)
    if isinstance(expected, str):
        return expected
    if not expected.measures:
        if limit_question and re.fullmatch(r"待定|按情况|视情况而定|同意|是|已?确认|按默认", answer):
            return "请向用户确认具体阈值、单位和比较边界，再更新答案与画布"
        return _UNVERIFIED
    if field and not any(m.subject == target for m in expected.measures):
        return f"请核对已确认条件对应的目标字段「{field}」及其阈值"
    if expected.logic and not all(m.operator for m in expected.measures):
        return _BOUNDARY_GAP
    if not expected.logic and not expected.measures[0].operator:
        directions = _QUESTION_DIRECTION.findall(question)
        if len(directions) == 1:
            bound = replace(expected.measures[0], operator=_OPERATOR[directions[0]])
            expected = replace(expected, measures=(bound,))

    # 属性备注可省略自身名称。关联规则必须点明字段，且不能跨规则或跨备注拼接条件。
    sources = [(text, implicit, names) for text in evidence]
    if include_rules:
        owner = item["name"]
        targets = {owner}
        targets.update(b["name"] for b in canvas["behaviors"] if b["object"] == owner)
        for rule in canvas["rules"]:
            if rule["applies_to"] in targets:
                aliases = names if rule["applies_to"] == owner else _field_names(canvas, rule)
                sources.append((rule["statement"], "", aliases))
    gap = f"请落实已确认的阈值「{answer[:120]}」，核对字段、数值、单位和比较边界"
    for text, implicit_field, aliases in sources:
        observed = _conditions(text, aliases, default_unit, implicit_field)
        if isinstance(observed, str):
            gap = observed
            continue
        if not expected.logic and observed.logic:
            gap = f"规则含额外的「{observed.logic}」条件，请核对「{answer[:120]}」的适用范围"
            continue
        if expected.logic and (
            expected.logic != observed.logic or len(expected.measures) != len(observed.measures)
        ):
            gap = f"请在同一条规则中用「{expected.logic}」完整落实「{answer[:120]}」"
            continue
        if not expected.covered_by(observed):
            continue
        exempt = expected.exempt
        if exempt is None and "审批" in question and observed.exempt is not None:
            exempt = bool(_EXEMPT.search(question))
        if exempt is None or exempt == observed.exempt:
            return None
        gap = _APPROVAL_GAP
    return gap


def validate_question_target(target: Mapping[str, Any]) -> None:
    """全局问题允许省略目标。指定目标时校验结构，允许先提问再补齐尚未存在的业务字段。"""
    if not target:
        return
    if set(target) - {"kind", "id", "name", "field"}:
        raise ValueError("澄清目标只支持 kind、id、name、field")
    kind = target.get("kind")
    if kind not in canvas_ops.CANVAS_KINDS:
        raise ValueError(f"kind 必须是画布类别 {' / '.join(canvas_ops.CANVAS_KINDS)}")
    name, target_id = target.get("name"), target.get("id")
    if name is not None and (not isinstance(name, str) or not name.strip()):
        raise ValueError("name 必须是非空元素技术名")
    if target_id is not None and not re.fullmatch(r"[1-9]\d*", str(target_id)):
        raise ValueError("id 必须是正整数")
    if not (name or target_id):
        raise ValueError("澄清目标必须指定元素技术名 name 或 ID")
    field = target.get("field", "")
    if not isinstance(field, str):
        # Pydantic 字段校验需抛 ValueError，TypeError 会越过工具参数校验。
        raise ValueError("field 必须是字段路径")  # noqa: TRY004
    if not field or field in canvas_ops.element_fields(kind):
        return
    if kind in {"objects", "actors", "behaviors"}:
        collection = "inputs" if kind == "behaviors" else "attributes"
        name, _, part = field.removeprefix(f"{collection}.").partition(".")
        if PROPERTY_NAME_PATTERN.fullmatch(name) and part in {"", "notes", "enum"}:
            return
    raise ValueError(f"字段路径不在 {kind} 定义中，请核对 field")


def _flow_list_matches(
    kind: str,
    item: Mapping[str, Any],
    field: str,
    answer: list[Any],
) -> bool:
    """按完整画布契约补齐答案默认值。未指定的子项 ID 由系统分配，其余字段逐项核对。"""
    model = canvas_ops.ProcessElement if kind == "processes" else canvas_ops.ScenarioElement
    payload = {"name": item["name"], field: answer}
    try:
        # JSON 中的 true 不能作为序号或子项 ID 1 销账。
        expected = model.model_validate(payload, strict=True).model_dump(mode="json")
    except ValidationError:
        return False
    if field == "steps":
        actual_rows = canvas_ops.ordered_steps(item)
        expected_rows = canvas_ops.ordered_steps(expected)
    else:
        actual_rows = item[field]
        expected_rows = expected[field]
    if len(actual_rows) != len(expected_rows):
        return False
    for actual, confirmed in zip(actual_rows, expected_rows, strict=True):
        if isinstance(confirmed, dict) and confirmed["id"] is None and isinstance(actual, Mapping):
            confirmed["id"] = actual.get("id")
        if actual != confirmed:
            return False
    return True


def _field_gap(
    canvas: Mapping[str, Any],
    kind: str,
    item: Mapping[str, Any],
    field: str,
    question: str,
    answer: str,
) -> str | None:
    collection = "inputs" if kind == "behaviors" else "attributes"
    attributes = item.get(collection, [])
    if field == "key_attribute" and kind in {"objects", "actors"}:
        key = re.sub(r"^(?:业务)?主键(?:为|是|用|[:：])\s*", "", answer)
        key = re.sub(r"\s*作为(?:业务)?主键$", "", key).strip(" `")
        if key.lower() in {"ok", "yes", "no"}:
            return _UNVERIFIED
        matches = [attr["name"] for attr in attributes if attr["display_name"] == key]
        if not PROPERTY_NAME_PATTERN.fullmatch(key):
            if len(matches) != 1:
                return _UNVERIFIED
            key = matches[0]
        if item.get("key_attribute") != key:
            return f"请将业务主键设为已确认的属性「{key}」"
        return None

    if field in canvas_ops.element_fields(kind):
        # 没有声明的可选字段不会出现在序列化画布里，不能误当作同名业务属性。
        value = item.get(field)
        if kind == "events" and field == "response_actions" and answer == "仅监控":
            if value != []:
                return "已确认仅监控，请明确将响应动作设为空列表"
            return None
        if isinstance(value, list) and answer.startswith("["):
            try:
                expected_list = json.loads(answer)
            except (ValueError, RecursionError):
                return _UNVERIFIED
            if (
                kind == "processes" and field in {"steps", "branches", "metrics"}
                or kind == "scenarios" and field in {"branches", "metrics"}
            ):
                matches = _flow_list_matches(kind, item, field, expected_list)
            else:
                matches = value == expected_list
            if not matches:
                return "该列表与已确认的决定不一致，请核对内容与顺序"
            return None
        if isinstance(value, bool) and answer.lower() in {"true", "false"}:
            if value != (answer.lower() == "true"):
                return "该开关与已确认的决定不一致，请核对"
            return None
        if value == [] and kind == "events" and field == "response_actions":
            return _UNVERIFIED
        if value is None or value == "" or value == []:
            return "该字段尚未填写，请核对已确认的决定"
        evidence = value if isinstance(value, list) else [value]
        texts = [entry for entry in evidence if isinstance(entry, str)]
        if not texts:
            return _UNVERIFIED
        return _threshold_gap(canvas, item, question, answer, texts)

    name, _, part = field.removeprefix(f"{collection}.").partition(".")
    if not PROPERTY_NAME_PATTERN.fullmatch(name) or part not in {"", "notes", "enum"}:
        return None
    attribute: dict[str, Any] = next((attr for attr in attributes if attr["name"] == name), {})
    if not attribute:
        return f"未找到目标字段「{name}」，请核对字段技术名"
    if part == "enum" or (not part and re.search(r"枚举|取值|有哪些状态|状态有哪些", question)):
        values = re.sub(r"^(?:枚举值?|取值|状态)(?:为|是|[:：])\s*", "", answer)
        expected = re.split(r"\s*[,，、/|]\s*", values)
        if len(expected) < 2 or not all(re.fullmatch(r"[\w-]+", value) for value in expected):
            return _UNVERIFIED
        if attribute.get("type_hint") != "enum" or set(attribute["enum"]) != set(expected):
            return f"请将字段枚举设为已确认的「{'、'.join(expected)}」"
        return None
    return _threshold_gap(
        canvas, item, question, answer, [attribute.get("notes", "")], name,
        include_rules=bool(attribute and kind == "objects" and not part),
    )


def answered_question_issue(
    canvas: Mapping[str, Any], question: Mapping[str, Any],
) -> dict[str, Any] | None:
    """只用指定元素和字段作证据，避免用同名字段或其他规则中的相同数值销账。"""
    target = question.get("target")
    if not isinstance(target, Mapping) or not target:
        return None
    kind = str(target.get("kind") or "")
    name = str(target.get("name") or "").strip()
    target_id = str(target.get("id") or "")
    text = str(question.get("question") or "")
    answer = str(question.get("answer") or "").strip().rstrip("。")
    field = str(target.get("field") or "").strip()
    if not field and kind == "rules":
        field = "statement"
    elif not field and "主键" in text:
        field = "key_attribute"
    code = "exploration_question_answer_unapplied"
    item: Mapping[str, Any] = {}
    gap: str | None
    try:
        validate_question_target(target)
    except ValueError as exc:
        # 历史问题的目标不可修改，报告复核建议，避免无效记录永久阻塞文档。
        gap = f"请人工复核旧问题的目标。{exc}"
        code = "exploration_question_target_unverified"
    else:
        for row in canvas[kind]:
            if target_id and str(row["id"]) != target_id:
                continue
            if name and row["name"] != name:
                continue
            item = row
            break
        if not item:
            gap = "未找到对应元素，请检查目标名称和 ID"
        elif not field:
            code = "exploration_question_target_unverified"
            gap = "未指明字段，请复核该决定是否已落实到画布"
        elif not answer:
            gap = "缺少明确答案，请复核"
        else:
            gap = _field_gap(canvas, kind, item, field, text, answer)
            if gap == _UNVERIFIED:
                code = "exploration_question_target_unverified"
    if not gap:
        return None
    label = item.get("name") or name or f"#{target_id}"
    return {
        "code": code,
        "kind": "question",
        "id": question.get("id"),
        "name": text[:80],
        "message": f"{kind}.{label}.{field}：{gap}",
        "field": field,
        "target_id": item.get("id") or target_id or None,
        "target_name": label,
    }
