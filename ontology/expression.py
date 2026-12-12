"""本体表达式的安全求值器：函数体、哨兵条件与过滤、动作校验共用，不用 eval。

语法与前端 mock 一致：`alias.prop`、数字、字符串、true / false / null、比较（== != === !== > >= < <=）、
&& || !（也认 and / or / not）、四则运算与 %、括号、函数调用。成员访问可以连写（a.b.c），作用在列表上
时逐项取值（objects.price）。裸标识符依次在 scope 的默认对象（键 ""）和各别名里查找。
求值失败（语法错误、未知函数、类型不对）返回 ExpressionError，调用方按「未命中」或「校验失败」处理。
"""

import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

_TOKEN = re.compile(
    r"\s*(?:"
    r"(?P<num>\d+(?:\.\d+)?)"
    r"|(?P<str>'[^']*'|\"[^\"]*\")"
    r"|(?P<ident>[A-Za-z_一-龥][\w一-龥]*)"
    r"|(?P<op>===|!==|>=|<=|==|!=|&&|\|\||[<>+\-*/%()!,.\[\]])"
    r")"
)
_MAX_LENGTH = 2000


class ExpressionError(Exception):
    """表达式不合法或求值失败。"""


@dataclass(frozen=True)
class _Token:
    kind: str
    value: str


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
        tokens.append(_Token(kind, value))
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
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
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
            self.take()
            right = self.parse_and()
            left = bool(left) or bool(right)
        return left

    def parse_and(self) -> Any:
        left = self.parse_compare()
        while self.is_op("&&", "and"):
            self.take()
            right = self.parse_compare()
            left = bool(left) and bool(right)
        return left

    def parse_compare(self) -> Any:
        left = self.parse_add()
        if self.is_op("==", "!=", "===", "!==", ">", ">=", "<", "<="):
            op = self.take().value
            right = self.parse_add()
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
        return left

    def parse_add(self) -> Any:
        left = self.parse_mul()
        while self.is_op("+", "-"):
            op = self.take().value
            right = self.parse_mul()
            if op == "+" and (isinstance(left, str) or isinstance(right, str)):
                left = f"{'' if left is None else left}{'' if right is None else right}"
            else:
                left = _tidy(
                    _number(left) + _number(right) if op == "+" else _number(left) - _number(right)
                )
        return left

    def parse_mul(self) -> Any:
        left = self.parse_unary()
        while self.is_op("*", "/", "%"):
            op = self.take().value
            right = _number(self.parse_unary())
            if op != "*" and right == 0:
                raise ExpressionError("除数为 0")
            value = _number(left)
            left = _tidy(
                value * right if op == "*" else value / right if op == "/" else value % right
            )
        return left

    def parse_unary(self) -> Any:
        if self.is_op("!", "not"):
            self.take()
            return not self.parse_unary()
        if self.is_op("-"):
            self.take()
            return _tidy(-_number(self.parse_unary()))
        return self.parse_postfix()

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
