"""A small filter language for tables, compiled to a pyarrow compute expression.

    level > 500 and variable in ("t", "u")
    not (step == 0 or valid_time >= "2024-01-02")
    variable contains "temp" and value is not null
    `2t` > 280

Nothing here is evaluated as Python: the text is tokenised and parsed by a hand-written recursive-descent parser, and
the result is a `pyarrow.compute.Expression` that Arrow evaluates. This module imports the standard library and
pyarrow only.

Grammar (keywords are case-insensitive)::

    expr  := or_
    or_   := and_ ("or" and_)*
    and_  := not_ ("and" not_)*
    not_  := "not" not_ | "(" expr ")" | pred
    pred  := col OP lit | col "in" "(" lit ("," lit)* ")" | col "is" ["not"] "null"
           | col ("contains" | "startswith" | "endswith") STRING
    OP    := == | = | != | < | <= | > | >=
    col   := [A-Za-z_][A-Za-z0-9_.]* | `back-quoted name`
    lit   := number | "string" | 'string' | true | false

Text with no operator and no keyword (``temperature``) is a free-text search: a case-insensitive substring match over
every string column.
"""

from __future__ import annotations

import difflib
import re
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as _pc

pc: Any = _pc  # the functions of pyarrow.compute are generated at import time, invisible to type checkers

__all__ = ["FilterError", "compile_filter"]


class FilterError(ValueError):
    """The filter text could not be understood. ``position`` is the offset of the problem in the text, if known."""

    def __init__(self, message: str, position: int | None = None) -> None:
        super().__init__(
            message if position is None else f"{message} (at position {position})"
        )
        self.message = message
        self.position = position


# ---------------------------------------------------------------------------------------------------------------------
# tokens
# ---------------------------------------------------------------------------------------------------------------------

_KEYWORDS = {
    "and",
    "or",
    "not",
    "in",
    "is",
    "null",
    "contains",
    "startswith",
    "endswith",
    "true",
    "false",
}
#: the keywords that make text a structured filter rather than a free-text search
_OPERATOR_WORDS = re.compile(
    r"\b(and|or|not|in|is|contains|startswith|endswith)\b", re.IGNORECASE
)
_STRUCTURE_CHARS = re.compile(r"""[=<>!()'",`]""")
_NUMBER = re.compile(r"-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?")
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")
_OPERATORS = ("==", "!=", "<=", ">=", "=", "<", ">")


@dataclass(frozen=True)
class _Token:
    kind: str  # ident, column (back-quoted), keyword, number, string, op, lparen, rparen, comma, end
    value: Any
    position: int

    def describe(self) -> str:
        return "the end of the filter" if self.kind == "end" else repr(self.value)


def _tokenise(text: str) -> list[_Token]:
    tokens: list[_Token] = []
    i, n = 0, len(text)
    while i < n:
        char = text[i]
        if char.isspace():
            i += 1
        elif char in "\"'":
            start, i = i, i + 1
            out = []
            while True:
                if i >= n:
                    raise FilterError(
                        "unclosed string: the closing quote is missing", start
                    )
                if text[i] == "\\" and i + 1 < n:
                    out.append(text[i + 1])
                    i += 2
                elif text[i] == char:
                    i += 1
                    break
                else:
                    out.append(text[i])
                    i += 1
            tokens.append(_Token("string", "".join(out), start))
        elif char == "`":
            end = text.find("`", i + 1)
            if end < 0:
                raise FilterError("unclosed back-quote in a column name", i)
            if end == i + 1:
                raise FilterError("empty column name", i)
            tokens.append(_Token("column", text[i + 1 : end], i))
            i = end + 1
        elif char == "(":
            tokens.append(_Token("lparen", char, i))
            i += 1
        elif char == ")":
            tokens.append(_Token("rparen", char, i))
            i += 1
        elif char == ",":
            tokens.append(_Token("comma", char, i))
            i += 1
        elif match := next((op for op in _OPERATORS if text.startswith(op, i)), None):
            tokens.append(_Token("op", match, i))
            i += len(match)
        elif (m := _NUMBER.match(text, i)) and (char.isdigit() or char in "-."):
            literal = m.group()
            is_int = re.fullmatch(r"-?\d+", literal) is not None
            tokens.append(
                _Token("number", int(literal) if is_int else float(literal), i)
            )
            i = m.end()
        elif m := _IDENT.match(text, i):
            word = m.group()
            kind = "keyword" if word.lower() in _KEYWORDS else "ident"
            tokens.append(_Token(kind, word.lower() if kind == "keyword" else word, i))
            i = m.end()
        else:
            raise FilterError(f"unexpected character {char!r}", i)
    tokens.append(_Token("end", None, n))
    return tokens


# ---------------------------------------------------------------------------------------------------------------------
# typing helpers
# ---------------------------------------------------------------------------------------------------------------------


def _is_text(type_: pa.DataType) -> bool:
    return pa.types.is_string(type_) or pa.types.is_large_string(type_)


def _value_type(type_: pa.DataType) -> pa.DataType:
    return type_.value_type if pa.types.is_dictionary(type_) else type_


def _literal(value: Any, type_: pa.DataType, position: int) -> pa.Scalar:
    """The literal as a scalar of the column's type (a non-integral float against an integer column stays a float)."""
    try:
        scalar = pa.scalar(value)
        if (
            pa.types.is_integer(type_)
            and isinstance(value, float)
            and not value.is_integer()
        ):
            return scalar
        if (
            pa.types.is_timestamp(type_)
            and type_.tz is not None
            and isinstance(value, str)
        ):
            try:
                return scalar.cast(type_)
            except pa.ArrowInvalid:  # no zone offset in the text: it is UTC
                return scalar.cast(pa.timestamp(type_.unit)).cast(type_)
        return scalar.cast(type_)
    except (pa.ArrowException, ValueError, OverflowError, TypeError) as error:
        raise FilterError(
            f"cannot use {value!r} as a value of a {type_} column", position
        ) from error


def _literals(values: list[tuple[Any, int]], type_: pa.DataType) -> pa.Array:
    for value, position in values:
        _literal(
            value, type_, position
        )  # reports the offending literal with its position
    try:
        scalars = [_literal(value, type_, position) for value, position in values]
        if pa.types.is_timestamp(type_):
            # the stored integers: as_py() of a zoned timestamp needs a time zone database, absent on a bare Windows
            return pa.array([s.value for s in scalars], pa.int64()).cast(type_)
        return pa.array([s.as_py() for s in scalars], type_)
    except (pa.ArrowException, ValueError, OverflowError, TypeError) as error:
        raise FilterError(
            f"the values cannot be used in a {type_} column", values[0][1]
        ) from error


# ---------------------------------------------------------------------------------------------------------------------
# parser
# ---------------------------------------------------------------------------------------------------------------------


class _Parser:
    def __init__(self, tokens: list[_Token], schema: pa.Schema) -> None:
        self.tokens = tokens
        self.schema = schema
        self.index = 0

    @property
    def current(self) -> _Token:
        return self.tokens[self.index]

    def advance(self) -> _Token:
        token = self.current
        if token.kind != "end":
            self.index += 1
        return token

    def at_keyword(self, word: str) -> bool:
        return self.current.kind == "keyword" and self.current.value == word

    def fail(self, expected: str) -> FilterError:
        return FilterError(
            f"expected {expected}, found {self.current.describe()}",
            self.current.position,
        )

    def parse(self) -> _pc.Expression:
        expression = self.or_()
        if self.current.kind != "end":
            raise self.fail("'and', 'or' or the end of the filter")
        return expression

    def or_(self) -> _pc.Expression:
        expression = self.and_()
        while self.at_keyword("or"):
            self.advance()
            expression = expression | self.and_()
        return expression

    def and_(self) -> _pc.Expression:
        expression = self.not_()
        while self.at_keyword("and"):
            self.advance()
            expression = expression & self.not_()
        return expression

    def not_(self) -> _pc.Expression:
        if self.at_keyword("not"):
            self.advance()
            return ~self.not_()
        if self.current.kind == "lparen":
            self.advance()
            expression = self.or_()
            if self.current.kind != "rparen":
                raise self.fail("')'")
            self.advance()
            return expression
        return self.pred()

    # a column reference ---------------------------------------------------------------------------------------------

    def column(self) -> tuple[_pc.Expression, pa.DataType]:
        token = self.current
        if token.kind not in ("ident", "column"):
            raise self.fail("a column name")
        self.advance()
        name = token.value
        if name not in self.schema.names:
            message = f"unknown column {name!r}"
            close = difflib.get_close_matches(
                name, self.schema.names, n=1, cutoff=0.5
            ) or difflib.get_close_matches(
                name.lower(), [n.lower() for n in self.schema.names], n=1, cutoff=0.5
            )
            if close:
                suggestion = next(
                    (n for n in self.schema.names if n.lower() == close[0].lower()),
                    close[0],
                )
                message += f"; did you mean {suggestion!r}?"
            raise FilterError(message, token.position)
        type_ = self.schema.field(name).type
        expression = pc.field(name)
        if pa.types.is_dictionary(type_):
            type_ = type_.value_type
            expression = expression.cast(type_)
        return expression, type_

    def literal(self) -> tuple[Any, int]:
        token = self.current
        if token.kind in ("number", "string"):
            self.advance()
            return token.value, token.position
        if token.kind == "keyword" and token.value in ("true", "false"):
            self.advance()
            return token.value == "true", token.position
        if token.kind in ("ident", "column"):
            raise FilterError(
                f"expected a value, found the name {token.value!r}; put text in quotes (comparing two columns is not supported)",
                token.position,
            )
        raise self.fail("a value (a number, a quoted string, true or false)")

    # predicates -----------------------------------------------------------------------------------------------------

    def pred(self) -> _pc.Expression:
        expression, type_ = self.column()
        token = self.current
        if token.kind == "op":
            self.advance()
            value, position = self.literal()
            scalar = _literal(value, type_, position)
            return _COMPARE[token.value](expression, scalar)
        if token.kind != "keyword":
            raise self.fail(
                "an operator (==, !=, <, <=, >, >=, in, is null, contains ...)"
            )
        word = token.value
        if word == "in":
            self.advance()
            return expression.isin(self.value_list(type_))
        if word == "is":
            self.advance()
            negate = False
            if self.at_keyword("not"):
                self.advance()
                negate = True
            if not self.at_keyword("null"):
                raise self.fail("'null'")
            self.advance()
            return ~expression.is_null() if negate else expression.is_null()
        if word in ("contains", "startswith", "endswith"):
            if not _is_text(type_):
                raise FilterError(
                    f"{word!r} needs a text column, not {type_}", token.position
                )
            self.advance()
            if self.current.kind != "string":
                raise self.fail("a quoted string")
            pattern = self.advance().value
            function = {
                "contains": pc.match_substring,
                "startswith": pc.starts_with,
                "endswith": pc.ends_with,
            }[word]
            return function(expression, pattern)
        raise self.fail("an operator (==, !=, <, <=, >, >=, in, is null, contains ...)")

    def value_list(self, type_: pa.DataType) -> pa.Array:
        if self.current.kind != "lparen":
            raise self.fail("'(' after 'in'")
        open_position = self.advance().position
        if self.current.kind == "rparen":
            raise FilterError("'in' needs at least one value", open_position)
        values = [self.literal()]
        while self.current.kind == "comma":
            self.advance()
            values.append(self.literal())
        if self.current.kind != "rparen":
            raise self.fail("',' or ')'")
        self.advance()
        return _literals(values, type_)


_COMPARE = {
    "==": lambda a, b: a == b,
    "=": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
}


# ---------------------------------------------------------------------------------------------------------------------
# entry point
# ---------------------------------------------------------------------------------------------------------------------


def _free_text(text: str, schema: pa.Schema) -> _pc.Expression:
    needle = text.strip()
    columns = [field.name for field in schema if _is_text(_value_type(field.type))]
    if not columns:
        raise FilterError(
            "there is no text column to search; write a condition such as level > 500"
        )
    expression = None
    for name in columns:
        column = pc.field(name)
        if pa.types.is_dictionary(schema.field(name).type):
            column = column.cast(_value_type(schema.field(name).type))
        match = pc.match_substring(column, needle, ignore_case=True)
        expression = match if expression is None else expression | match
    return expression


def compile_filter(text: str, schema: pa.Schema) -> _pc.Expression:
    """
    Compile filter text against a schema into a ``pyarrow.compute.Expression``.

    Rows where the condition is null (a comparison against a missing value) are not kept by ``Table.filter``.
    Raises `FilterError` (a ValueError with a ``position``) for text that cannot be understood.
    """
    if not isinstance(text, str) or not text.strip():
        raise FilterError("the filter is empty")
    if not _STRUCTURE_CHARS.search(text) and not _OPERATOR_WORDS.search(text):
        return _free_text(text, schema)
    return _Parser(_tokenise(text), schema).parse()
