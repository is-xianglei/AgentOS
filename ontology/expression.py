"""本体表达式的安全求值器：函数体、哨兵条件与过滤、动作校验共用，不用 eval。

语法与前端 mock 一致：`alias.prop`、数字、字符串、true / false / null、比较（== != === !== > >= < <=）、
&& || !（也认 and / or / not）、四则运算与 %、括号、函数调用。成员访问可以连写（a.b.c），作用在列表上
时逐项取值（objects.price）。裸标识符依次在 scope 的默认对象（键 ""）和各别名里查找。
求值失败（语法错误、未知函数、类型不对）返回 ExpressionError，调用方按「未命中」或「校验失败」处理。
"""

import inspect
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel

_TOKEN = re.compile(
    r"\s*(?:"
    r"(?P<num>\d+(?:\.\d+)?)"
    r"|(?P<str>'[^']*'|\"[^\"]*\")"
    r"|(?P<ident>[A-Za-z_一-龥][\w一-龥]*)"
    r"|(?P<op>===|!==|>=|<=|==|!=|&&|\|\||[<>+\-*/%()!,.\[\]])"
    r")"
)
_MAX_LENGTH = 2000
_COMPARISONS = ("==", "!=", "===", "!==", ">", ">=", "<", "<=")
_RESERVED = {"true", "false", "null", "None", "undefined", "not"}


class ExpressionError(Exception):
    """表达式不合法或求值失败。"""


class ExpressionReferenceError(ExpressionError):
    """字段解析失败。位置按原始表达式的字符计数，从 1 开始。"""

    def __init__(
        self,
        code: Literal["unknown_field", "ambiguous_field"],
        path: str,
        position: int,
        candidates: tuple[str, ...],
    ) -> None:
        self.code = code
        self.path = path
        self.position = position
        self.candidates = candidates
        issue = "字段来源不唯一" if code == "ambiguous_field" else "未声明的字段"
        hint = "、".join(candidates[:8]) or "当前作用域没有可用字段"
        if len(candidates) > 8:
            hint += f" 等 {len(candidates)} 项"
        super().__init__(f"第 {position} 个字符，{issue}：{path}。可用引用：{hint}")


def _check_identifier(value: str) -> None:
    match = _TOKEN.fullmatch(value)
    if not match or match.lastgroup != "ident" or match.group("ident") != value:
        raise ExpressionError(f"非法的字段或别名：{value}")


class FieldOperand(BaseModel, extra="forbid"):
    source: str
    property: str

    def to_source(self) -> str:
        _check_identifier(self.source)
        _check_identifier(self.property)
        if self.source in _RESERVED:
            raise ExpressionError(f"不能使用保留字作为别名：{self.source}")
        return f"{self.source}.{self.property}"


class LiteralOperand(BaseModel, extra="forbid", strict=True):
    literal: str | float | bool | None

    def to_source(self) -> str:
        value = self.literal
        if value is None:
            return "null"
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, str):
            # 执行器没有反斜杠转义。含两种引号的值只能通过参数引用。
            quote = '"' if "'" in value else "'"
            if quote in value:
                raise ExpressionError("同时包含单双引号的常量请通过参数传入")
            return f"{quote}{value}{quote}"
        if not math.isfinite(value):
            raise ExpressionError("数值常量必须有限")
        if value.is_integer():
            return str(int(value))
        return format(Decimal(str(value)), "f")


class BinaryExpression(BaseModel, extra="forbid"):
    """将常见比较、算术的操作数与运算符分开声明，字段授权由编译器统一检查。"""

    left: FieldOperand | LiteralOperand
    operator: Literal["==", "!=", ">", ">=", "<", "<=", "+", "-", "*", "/", "%"]
    right: FieldOperand | LiteralOperand


@dataclass(frozen=True)
class _Token:
    kind: str
    value: str
    start: int


def _tokenize(source: str) -> list[_Token]:
    if len(source) > _MAX_LENGTH:
        raise ExpressionError("表达式过长")
    tokens: list[_Token] = []
    index = 0
    stripped = source.rstrip()
    while index < len(stripped):
        match = _TOKEN.match(stripped, index)
        if match is None or match.end() == index:
            raise ExpressionError(f"无法识别的字符：{stripped[index]}")
        kind = match.lastgroup or ""
        value = match.group(kind)
        if kind == "str":
            value = value[1:-1]
        tokens.append(_Token(kind, value, match.start(kind)))
        index = match.end()
    return tokens


def _number(value: Any) -> float:
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    if value is None or value == "":
        raise ExpressionError("空值不能参与数值运算")
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ExpressionError(f"不是数字：{value!r}") from exc


def _tidy(value: float) -> int | float:
    return int(value) if math.isfinite(value) and value.is_integer() else value


def _loose_equal(left: Any, right: Any) -> bool:
    if left == right:
        return True
    if left is None or right is None:
        return False
    return str(left) == str(right)


def _parse_time(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError as exc:
        raise ExpressionError(f"不是时间：{value!r}") from exc
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _values(args: Sequence[Any]) -> list[Any]:
    if len(args) == 1 and isinstance(args[0], list):
        return [item for item in args[0] if item is not None]
    return [item for item in args if item is not None]


def _functions(now: datetime) -> dict[str, Callable[..., Any]]:
    def since(unit: float) -> Callable[[Any], float]:
        return lambda value: (now - _parse_time(value)).total_seconds() / unit

    def aggregate(fn: Callable[[list[float]], float]) -> Callable[..., Any]:
        def run(*args: Any) -> Any:
            numbers = [_number(item) for item in _values(args)]
            return _tidy(fn(numbers)) if numbers else None

        return run

    return {
        "minutes_since": since(60),
        "hours_since": since(3600),
        "days_since": since(86400),
        "now": lambda: now.isoformat().replace("+00:00", "Z"),
        "abs": lambda value: _tidy(abs(_number(value))),
        "round": lambda value, digits=0: _tidy(round(_number(value), int(_number(digits)))),
        "floor": lambda value: _tidy(math.floor(_number(value))),
        "ceil": lambda value: _tidy(math.ceil(_number(value))),
        "min": aggregate(min),
        "max": aggregate(max),
        "sum": aggregate(sum),
        "avg": aggregate(lambda items: sum(items) / len(items)),
        "count": lambda *args: len(_values(args)),
        "len": lambda value: len(value) if isinstance(value, (str, list, dict)) else 0,
        "lower": lambda value: str(value).lower() if value is not None else None,
        "upper": lambda value: str(value).upper() if value is not None else None,
        "contains": lambda container, item: (
            item in container
            if isinstance(container, list)
            else str(item) in str(container)
            if container is not None
            else False
        ),
        "coalesce": lambda *args: next((item for item in args if item is not None), None),
        "if": lambda cond, yes, no=None: yes if cond else no,
        "number": lambda value: _tidy(_number(value)),
        "string": lambda value: "" if value is None else str(value),
    }


class _Parser:
    def __init__(self, tokens: list[_Token], scope: Mapping[str, Any], now: datetime):
        self.tokens = tokens
        self.index = 0
        self.scope = scope
        self.functions = _functions(now)

    def peek(self) -> _Token | None:
        return self.tokens[self.index] if self.index < len(self.tokens) else None

    def take(self) -> _Token:
        token = self.peek()
        if token is None:
            raise ExpressionError("表达式不完整")
        self.index += 1
        return token

    def is_op(self, *values: str) -> bool:
        token = self.peek()
        return token is not None and (
            (token.kind == "op" and token.value in values)
            or (token.kind == "ident" and token.value in values)
        )

    def parse(self) -> Any:
        value = self.parse_or()
        if self.index != len(self.tokens):
            raise ExpressionError(f"意外的符号：{self.tokens[self.index].value}")
        return value

    def parse_or(self) -> Any:
        left = self.parse_and()
        while self.is_op("||", "or"):
            left = self.binary(self.take().value, left, self.parse_and())
        return left

    def parse_and(self) -> Any:
        left = self.parse_compare()
        while self.is_op("&&", "and"):
            left = self.binary(self.take().value, left, self.parse_compare())
        return left

    def parse_compare(self) -> Any:
        left = self.parse_add()
        if self.is_op(*_COMPARISONS):
            return self.binary(self.take().value, left, self.parse_add())
        return left

    def parse_add(self) -> Any:
        left = self.parse_mul()
        while self.is_op("+", "-"):
            left = self.binary(self.take().value, left, self.parse_mul())
        return left

    def parse_mul(self) -> Any:
        left = self.parse_unary()
        while self.is_op("*", "/", "%"):
            left = self.binary(self.take().value, left, self.parse_unary())
        return left

    def parse_unary(self) -> Any:
        if self.is_op("!", "not", "-"):
            return self.unary(self.take().value, self.parse_unary())
        return self.parse_postfix()

    def unary(self, op: str, value: Any) -> Any:
        if op == "-":
            return _tidy(-_number(value))
        return not value

    def binary(self, op: str, left: Any, right: Any) -> Any:
        if op in {"||", "or"}:
            return bool(left) or bool(right)
        if op in {"&&", "and"}:
            return bool(left) and bool(right)
        if op in _COMPARISONS:
            if op in {"==", "==="}:
                return _loose_equal(left, right)
            if op in {"!=", "!=="}:
                return not _loose_equal(left, right)
            if left is None or right is None:
                return False
            if isinstance(left, str) and isinstance(right, str):
                try:
                    lnum, rnum = float(left), float(right)
                except ValueError:
                    lnum, rnum = None, None
                if lnum is None:
                    return {
                        ">": left > right,
                        ">=": left >= right,
                        "<": left < right,
                        "<=": left <= right,
                    }[op]
                left, right = lnum, rnum
            lv, rv = _number(left), _number(right)
            return {">": lv > rv, ">=": lv >= rv, "<": lv < rv, "<=": lv <= rv}[op]
        if op == "+" and (isinstance(left, str) or isinstance(right, str)):
            return f"{'' if left is None else left}{'' if right is None else right}"
        if op == "+":
            return _tidy(_number(left) + _number(right))
        if op == "-":
            return _tidy(_number(left) - _number(right))
        divisor = _number(right)
        if op != "*" and divisor == 0:
            raise ExpressionError("除数为 0")
        value = _number(left)
        if op == "*":
            return _tidy(value * divisor)
        if op == "/":
            return _tidy(value / divisor)
        return _tidy(value % divisor)

    def parse_postfix(self) -> Any:
        value = self.parse_primary()
        while self.is_op(".", "["):
            op = self.take().value
            if op == ".":
                name = self.take()
                if name.kind != "ident":
                    raise ExpressionError("属性名缺失")
                value = _member(value, name.value)
            else:
                key = self.parse_or()
                if not self.is_op("]"):
                    raise ExpressionError("缺少右方括号")
                self.take()
                value = _index(value, key)
        return value

    def parse_primary(self) -> Any:
        token = self.take()
        if token.kind == "num":
            return _tidy(float(token.value))
        if token.kind == "str":
            return token.value
        if token.kind == "op" and token.value == "(":
            value = self.parse_or()
            if not self.is_op(")"):
                raise ExpressionError("缺少右括号")
            self.take()
            return value
        if token.kind == "ident":
            if token.value == "true":
                return True
            if token.value == "false":
                return False
            if token.value in {"null", "None", "undefined"}:
                return None
            if self.is_op("("):
                return self.call(token.value)
            return self.lookup(token.value)
        raise ExpressionError(f"意外的符号：{token.value}")

    def call(self, name: str) -> Any:
        self.take()
        args: list[Any] = []
        while not self.is_op(")"):
            args.append(self.parse_or())
            if self.is_op(","):
                self.take()
            elif not self.is_op(")"):
                raise ExpressionError("参数列表不完整")
        self.take()
        fn = self.functions.get(name)
        if fn is None:
            raise ExpressionError(f"不支持的函数：{name}")
        return self.invoke(name, fn, args)

    def invoke(self, name: str, fn: Callable[..., Any], args: list[Any]) -> Any:
        try:
            return fn(*args)
        except ExpressionError:
            raise
        except (TypeError, ValueError, ArithmeticError) as exc:
            raise ExpressionError(f"函数 {name} 调用失败：{exc}") from exc

    def lookup(self, name: str) -> Any:
        if name in self.scope:
            return self.scope[name]
        default = self.scope.get("")
        if isinstance(default, Mapping) and name in default:
            return default[name]
        raise ExpressionError(f"未知标识：{name}")


@dataclass(frozen=True)
class _DraftValue:
    """含字段引用的子表达式。记录类型与结构以识别非法运算、同一字段的自比较。"""

    operator: str
    operands: tuple[Any, ...]
    kind: str | None = None


_TYPES = {"integer": "number", "decimal": "number", "enum": "string", "reference": "string"}


def _value_type(value: Any) -> str | None:
    if isinstance(value, _DraftValue):
        return value.kind
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, str):
        return "string"
    return "number"


def _require_type(value: Any, expected: str, purpose: str) -> None:
    actual = _value_type(value)
    if actual is None or actual == expected:
        return
    if isinstance(value, str) and expected in ("date", "datetime"):
        _parse_time(value)
        return
    raise ExpressionError(f"{purpose}需要 {expected}，实际为 {actual}")


class _DraftParser(_Parser):
    """复用执行器语法，在没有实例数据时检查草稿字段与运算。"""

    def __init__(
        self,
        tokens: list[_Token],
        fields: Mapping[str, set[str]],
        *,
        object_names: Mapping[str, str] | None = None,
        field_types: Mapping[str, Mapping[str, str]] | None = None,
    ) -> None:
        # 常量折叠不能依赖校验时间，实际执行仍使用调用方传入的时间。
        super().__init__(tokens, {}, datetime(2000, 1, 1, tzinfo=UTC))
        self.fields = fields
        self.object_names = object_names
        self.field_types = field_types or {}
        self.replacements: list[tuple[int, int, str]] = []
        self.uses_clock = False

    def _resolve(self, prefix: str, name: str, position: int) -> str:
        # 校验已有表达式时只接受运行态可读的名称；新建草稿时才允许推导。
        aliases = []
        if prefix in self.fields:
            aliases = [prefix]
        elif self.object_names is not None:
            if not prefix:
                aliases = [a for a, keys in self.fields.items() if name in keys]
            else:
                for alias, obj in self.object_names.items():
                    if alias and prefix == obj and alias in self.fields:
                        aliases.append(alias)
                if not aliases and prefix == "target" and "object" in self.fields:
                    aliases = ["object"]
        if len(aliases) == 1 and name in self.fields[aliases[0]]:
            return aliases[0]

        path = f"{prefix}.{name}" if prefix else name
        if len(aliases) > 1:
            matches = sorted(f"{alias}.{name}" for alias in aliases if name in self.fields[alias])
            if matches:
                raise ExpressionReferenceError("ambiguous_field", path, position, tuple(matches))
        choices = []
        scope = aliases or list(self.fields)
        for alias in scope:
            for prop in self.fields[alias]:
                choices.append(f"{alias}.{prop}" if alias else prop)
        choices.sort(key=lambda item: (item.split(".")[-1] != name, item))
        raise ExpressionReferenceError("unknown_field", path, position, tuple(choices))

    def lookup(self, name: str) -> _DraftValue:
        start = self.tokens[self.index - 1].start
        prefix = ""
        if self.is_op("."):
            prefix = name
            self.take()
            field = self.take()
            if field.kind != "ident":
                raise ExpressionError(f"第 {field.start + 1} 个字符，属性名缺失")
            name = field.value
        elif name in self.fields:
            raise ExpressionError(f"第 {start + 1} 个字符，请指定 {name} 的属性名")
        alias = self._resolve(prefix, name, start + 1)
        if self.object_names is not None and alias:
            _check_identifier(alias)
            if alias in _RESERVED:
                raise ExpressionError(f"不能使用保留字作为别名：{alias}")
            end = self.tokens[self.index - 1].start + len(name)
            self.replacements.append((start, end, f"{alias}.{name}"))
        kind = self.field_types.get(alias, {}).get(name)
        if kind:
            kind = _TYPES.get(kind, kind)
        return _DraftValue("field", (alias, name), kind)

    def parse_postfix(self) -> Any:
        value = self.parse_primary()
        if self.is_op(".", "["):
            raise ExpressionError("草稿表达式仅支持直接引用已声明的字段")
        return value

    def unary(self, op: str, value: Any) -> Any:
        if not isinstance(value, _DraftValue):
            return super().unary(op, value)
        kind = "number" if op == "-" else "boolean"
        _require_type(value, kind, op)
        return _DraftValue(op, (value,), kind)

    def binary(self, op: str, left: Any, right: Any) -> Any:
        dynamic_left = isinstance(left, _DraftValue)
        dynamic_right = isinstance(right, _DraftValue)
        if not dynamic_left and not dynamic_right:
            return super().binary(op, left, right)
        if op in {"/", "%"} and not dynamic_right and _number(right) == 0:
            raise ExpressionError("除数为 0")
        lhs, rhs = _value_type(left), _value_type(right)
        if op in _COMPARISONS:
            if left == right:
                raise ExpressionError("比较两端不能是同一表达式")
            null_check = "null" in (lhs, rhs) and op in {"==", "!=", "===", "!=="}
            if lhs and rhs and lhs != rhs and not null_check:
                if isinstance(left, str) and rhs in ("date", "datetime"):
                    _require_type(left, rhs, op)
                else:
                    _require_type(right, lhs, op)
            kind = "boolean"
        elif op in {"||", "or", "&&", "and"}:
            if not (dynamic_left and dynamic_right):
                raise ExpressionError("逻辑运算不能使用固定条件")
            _require_type(left, "boolean", op)
            _require_type(right, "boolean", op)
            kind = "boolean"
        elif op == "+" and "string" in (lhs, rhs):
            kind = "string"
        else:
            _require_type(left, "number", op)
            _require_type(right, "number", op)
            kind = "number"
        return _DraftValue(op, (left, right), kind)

    def invoke(self, name: str, fn: Callable[..., Any], args: list[Any]) -> Any:
        if name in {"now", "minutes_since", "hours_since", "days_since"}:
            self.uses_clock = True
        if not any(isinstance(arg, _DraftValue) for arg in args):
            return super().invoke(name, fn, args)
        try:
            inspect.signature(fn).bind(*args)
        except TypeError as exc:
            raise ExpressionError(f"函数 {name} 的参数数量不正确") from exc
        kind: str | None = "number"
        if name == "contains":
            if args[1] == "":
                raise ExpressionError("包含条件的查找内容不能为空")
            kind = "boolean"
        elif name in {"lower", "upper", "string"}:
            kind = "string"
        elif name in {"if", "coalesce"}:
            values = args
            if name == "if":
                if not isinstance(args[0], _DraftValue) or args[0].kind != "boolean":
                    raise ExpressionError("if 的首个参数应为业务判断条件")
                if len(args) == 3 and args[1] == args[2]:
                    raise ExpressionError("if 的两个分支不能相同")
                values = args[1:]
            kinds = {_value_type(value) for value in values} - {"null"}
            if None not in kinds and len(kinds) > 1:
                raise ExpressionError(f"函数 {name} 的返回值类型不一致")
            kind = next(iter(kinds)) if len(kinds) == 1 else None
        elif name in {"minutes_since", "hours_since", "days_since"}:
            if _value_type(args[0]) not in (None, "date", "datetime", "string"):
                raise ExpressionError(f"函数 {name} 需要时间字段")
        elif name in {"abs", "floor", "ceil", "round", "min", "max", "sum", "avg"}:
            for arg in args:
                _require_type(arg, "number", name)
        return _DraftValue(name, tuple(args), kind)

    def check(self, *, condition: bool, allow_clock: bool) -> Any:
        if not self.tokens:
            raise ExpressionError("表达式为空")
        try:
            result = self.parse()
        except RecursionError as exc:
            raise ExpressionError("表达式嵌套过深") from exc
        if self.uses_clock and not allow_clock:
            raise ExpressionError("依赖当前时间的条件需配置定期扫描及间隔")
        if condition and (not isinstance(result, _DraftValue) or result.kind != "boolean"):
            raise ExpressionError("条件必须是引用业务字段的布尔表达式")
        return result


def compile_draft_expression(
    source: str | BinaryExpression,
    fields: Mapping[str, set[str]],
    *,
    object_names: Mapping[str, str] | None = None,
    field_types: Mapping[str, Mapping[str, str]] | None = None,
    condition: bool = False,
    allow_clock: bool = True,
    expected_type: str | None = None,
) -> str:
    """编译到运行时字段路径。fields 是唯一授权来源，别名到类型名的映射只作消歧。"""
    if isinstance(source, BinaryExpression):
        source = f"{source.left.to_source()} {source.operator} {source.right.to_source()}"
    tokens = _tokenize(source)
    parser = _DraftParser(tokens, fields, object_names=object_names or {}, field_types=field_types)
    result = parser.check(condition=condition, allow_clock=allow_clock)
    if expected_type:
        _require_type(result, _TYPES.get(expected_type, expected_type), "表达式返回值")
    # 只替换解析为字段引用的区间，保留字符串、函数名和运算符的原始含义。
    fragments: list[str] = []
    previous = 0
    for start, end, path in parser.replacements:
        fragments.extend((source[previous:start], path))
        previous = end
    fragments.append(source[previous:])
    normalized = "".join(fragments)
    if len(normalized) > _MAX_LENGTH:
        raise ExpressionError("补全字段引用后表达式过长")
    return normalized


def validate_draft_expression(
    source: str,
    fields: Mapping[str, set[str]],
    *,
    condition: bool = False,
    allow_clock: bool = True,
) -> None:
    """原样检查表达式。空别名声明裸字段，业务条件必须产生依赖字段的布尔值。"""
    parser = _DraftParser(_tokenize(source), fields)
    parser.check(condition=condition, allow_clock=allow_clock)


def _member(value: Any, name: str) -> Any:
    if isinstance(value, Mapping):
        return value.get(name)
    if isinstance(value, list):
        return [item.get(name) if isinstance(item, Mapping) else None for item in value]
    return None


def _index(value: Any, key: Any) -> Any:
    if isinstance(value, Mapping):
        return value.get(str(key))
    if isinstance(value, list):
        try:
            return value[int(_number(key))]
        except IndexError:
            return None
    return None


def evaluate(source: str, scope: Mapping[str, Any], now: datetime | None = None) -> Any:
    """求值；失败抛 ExpressionError。"""
    if not source or not source.strip():
        raise ExpressionError("表达式为空")
    parser = _Parser(_tokenize(source), scope, now or datetime.now(UTC))
    return parser.parse()


def evaluate_bool(
    source: str | None, scope: Mapping[str, Any], now: datetime | None = None
) -> bool:
    """条件求值：空条件为真，求值失败为假。"""
    if not source or not source.strip():
        return True
    try:
        return bool(evaluate(source, scope, now))
    except ExpressionError:
        return False


def check_syntax(source: str) -> str | None:
    """只做词法与语法检查（标识符不解析）；合法返回 None，否则返回错误信息。"""
    try:
        tokens = _tokenize(source)
    except ExpressionError as exc:
        return str(exc)
    depth = 0
    for token in tokens:
        if token.kind == "op" and token.value in "([":
            depth += 1
        elif token.kind == "op" and token.value in ")]":
            depth -= 1
            if depth < 0:
                return "括号不匹配"
    return None if depth == 0 else "括号不匹配"
