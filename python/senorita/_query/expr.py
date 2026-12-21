"""Aggregation expressions (readme section 8.11).

An expression is compiled once into a function of a record:

* ``"$a.b"``: a field value; a path that crosses an array yields an array
* ``"$$ROOT"``: the whole record
* literals: numbers, strings that do not start with ``$``, ``None``, booleans
* ``{"$literal": value}`` or ``literal(value)``: ``value`` as is, even
  ``"$not-a-field"``. Outside input needs one of them: here a ``$`` is part of
  the language, so ``strict_values`` cannot tell input from a field reference.
* ``{"a": expr, ...}``: a dict of expressions; ``[expr, ...]``: a list
* operators: ``$add $subtract $multiply $divide $mod $abs``,
  ``$concat $toLower $toUpper``, ``$cond $ifNull``,
  ``$eq $ne $gt $gte $lt $lte``, ``$and $or $not``,
  ``$size $arrayElemAt $in``

Missing fields evaluate to :data:`MISSING`. Arithmetic and ``$concat`` on a
null or missing value give ``None``, as in MongoDB. Truthiness is MongoDB's:
``False``, ``None``, ``0`` and missing are false; everything else is true.
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import Any

from .._keys import encode_key
from ..errors import ValidationError, shown, types_of
from .builder import Condition, Field
from .operators import Literal, Trusted, unwrap
from .paths import split_path

__all__ = ["MISSING", "Expr", "compile_expr", "is_missing", "truthy"]


class _Missing:
    __slots__ = ()

    def __repr__(self) -> str:
        return "MISSING"


MISSING: Any = _Missing()

Expr = Callable[[Mapping[str, Any]], Any]

_MAX_DEPTH = 100


def is_missing(value: Any) -> bool:
    return value is MISSING


def truthy(value: Any) -> bool:
    if value is MISSING or value is None or value is False:
        return False
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        return value != 0
    return True


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def _nullish(value: Any) -> bool:
    return value is None or value is MISSING


def _numeric(a: Any, b: Any) -> tuple[Any, Any]:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        return Decimal(a), Decimal(b)
    return a, b


def _field(path: str) -> Expr:
    if path == "$ROOT" or path == "$CURRENT":
        return lambda doc: doc
    if path.startswith("$"):
        raise ValidationError(f"unknown variable ${path}; supported: $$ROOT, $$CURRENT")
    parts = split_path(path)
    return lambda doc: _walk(doc, parts)


def _walk(value: Any, parts: tuple[str, ...]) -> Any:
    """MongoDB expression paths: crossing an array maps over its elements
    (skipping those without the field) and always yields an array."""
    if not parts:
        return value
    if isinstance(value, Mapping):
        return _walk(value[parts[0]], parts[1:]) if parts[0] in value else MISSING
    if isinstance(value, list):
        out = []
        for element in value:
            if isinstance(element, (Mapping, list)):
                found = _walk(element, parts)
                if found is not MISSING:
                    out.append(found)
        return out
    return MISSING


def _key(value: Any) -> bytes:
    return encode_key(None if value is MISSING else value, "utc")


def _constant(value: Any) -> Expr:
    if isinstance(value, (Mapping, list, tuple, bytearray)):
        # A copy for each record: a later stage may change it in place.
        return lambda doc: copy.deepcopy(value)
    return lambda doc: value


def _out_of_range(op: str) -> ValidationError:
    """For numbers too big to divide as floats, or past Decimal's exponents."""
    return ValidationError(f"the result of {op} is out of range")


class _Compiler:
    def compile(self, spec: Any, depth: int = 0) -> Expr:
        if depth > _MAX_DEPTH:
            raise ValidationError("expression is nested too deeply")
        if isinstance(spec, str):
            if spec.startswith("$"):
                return _field(spec[1:])
            return lambda doc: spec
        if isinstance(spec, list):
            items = [self.compile(item, depth + 1) for item in spec]
            return lambda doc: [_none_if_missing(item(doc)) for item in items]
        if isinstance(spec, Mapping):
            keys = list(spec)
            if len(keys) == 1 and isinstance(keys[0], str) and keys[0].startswith("$"):
                return self.operator(keys[0], spec[keys[0]], depth)
            if any(isinstance(k, str) and k.startswith("$") for k in keys):
                found = ", ".join(shown(k) for k in keys[:5])
                raise ValidationError(f"an operator must be the only key in its dict: {found}")
            fields = {k: self.compile(v, depth + 1) for k, v in spec.items()}

            def build(doc: Mapping[str, Any]) -> dict[str, Any]:
                out = {}
                for name, item in fields.items():
                    value = item(doc)
                    if value is not MISSING:
                        out[name] = value
                return out

            return build
        if isinstance(spec, Literal):
            return _constant(spec.value)
        if isinstance(spec, (Field, Condition, Trusted)):
            raise ValidationError(
                "F and trusted() are for filters: in an expression, write a field as '$name' "
                "and an operator as a plain dict"
            )
        return lambda doc: spec  # numbers, None, booleans, dates, ...

    def args(self, op: str, arg: Any, depth: int, count: int | None = None) -> list[Expr]:
        items = arg if isinstance(arg, list) else [arg]
        if count is not None and len(items) != count:
            raise ValidationError(f"{op} takes {count} argument(s), got {len(items)}")
        return [self.compile(item, depth + 1) for item in items]

    def operator(self, op: str, arg: Any, depth: int) -> Expr:
        if op == "$literal":
            return _constant(unwrap(arg))
        if op in ("$add", "$multiply"):
            terms = self.args(op, arg, depth)

            def fold(doc: Mapping[str, Any]) -> Any:
                values = [t(doc) for t in terms]
                if any(_nullish(v) for v in values):
                    return None
                if not all(_is_number(v) for v in values):
                    raise ValidationError(f"{op} needs numbers, got {types_of(*values)}")
                total: Any = 0 if op == "$add" else 1
                try:
                    for v in values:
                        total, v = _numeric(total, v)
                        total = total + v if op == "$add" else total * v
                except ArithmeticError:
                    raise _out_of_range(op) from None
                return total

            return fold
        if op in ("$subtract", "$divide", "$mod"):
            left, right = self.args(op, arg, depth, 2)

            def binary(doc: Mapping[str, Any]) -> Any:
                a, b = left(doc), right(doc)
                if _nullish(a) or _nullish(b):
                    return None
                if not (_is_number(a) and _is_number(b)):
                    raise ValidationError(f"{op} needs numbers, got {types_of(a, b)}")
                if op != "$subtract" and b == 0:
                    raise ValidationError(f"{op} by zero")
                try:
                    a, b = _numeric(a, b)
                    if op == "$subtract":
                        return a - b
                    return a / b if op == "$divide" else a % b
                except ArithmeticError:
                    raise _out_of_range(op) from None

            return binary
        if op == "$abs":
            (inner,) = self.args(op, arg, depth, 1)

            def absolute(doc: Mapping[str, Any]) -> Any:
                v = inner(doc)
                if _nullish(v):
                    return None
                if not _is_number(v):
                    raise ValidationError(f"$abs needs a number, got {types_of(v)}")
                return abs(v)

            return absolute
        if op == "$concat":
            parts = self.args(op, arg, depth)

            def concat(doc: Mapping[str, Any]) -> Any:
                values = [p(doc) for p in parts]
                if any(_nullish(v) for v in values):
                    return None
                if not all(isinstance(v, str) for v in values):
                    raise ValidationError(f"$concat needs strings, got {types_of(*values)}")
                return "".join(values)

            return concat
        if op in ("$toLower", "$toUpper"):
            (inner,) = self.args(op, arg, depth, 1)

            def case(doc: Mapping[str, Any]) -> Any:
                v = inner(doc)
                if _nullish(v):
                    return ""
                text = v if isinstance(v, str) else str(v)
                return text.lower() if op == "$toLower" else text.upper()

            return case
        if op == "$cond":
            if isinstance(arg, Mapping):
                missing = {"if", "then", "else"} - set(arg)
                if missing or len(arg) != 3:
                    raise ValidationError("$cond needs exactly if, then and else")
                cond, then, other = (
                    self.compile(arg[k], depth + 1) for k in ("if", "then", "else")
                )
            else:
                cond, then, other = self.args(op, arg, depth, 3)
            return lambda doc: then(doc) if truthy(cond(doc)) else other(doc)
        if op == "$ifNull":
            value, fallback = self.args(op, arg, depth, 2)

            def if_null(doc: Mapping[str, Any]) -> Any:
                v = value(doc)
                return fallback(doc) if _nullish(v) else v

            return if_null
        if op in ("$eq", "$ne", "$gt", "$gte", "$lt", "$lte"):
            left, right = self.args(op, arg, depth, 2)
            test: Callable[[bytes, bytes], bool] = {
                "$eq": lambda a, b: a == b,
                "$ne": lambda a, b: a != b,
                "$gt": lambda a, b: a > b,
                "$gte": lambda a, b: a >= b,
                "$lt": lambda a, b: a < b,
                "$lte": lambda a, b: a <= b,
            }[op]
            return lambda doc: test(_key(left(doc)), _key(right(doc)))
        if op in ("$and", "$or"):
            items = self.args(op, arg, depth)
            if op == "$and":
                return lambda doc: all(truthy(i(doc)) for i in items)
            return lambda doc: any(truthy(i(doc)) for i in items)
        if op == "$not":
            (inner,) = self.args(op, arg, depth, 1)
            return lambda doc: not truthy(inner(doc))
        if op == "$size":
            (inner,) = self.args(op, arg, depth, 1)

            def size(doc: Mapping[str, Any]) -> int:
                v = inner(doc)
                if not isinstance(v, list):
                    raise ValidationError(f"$size needs an array, got {types_of(v)}")
                return len(v)

            return size
        if op == "$arrayElemAt":
            array, index = self.args(op, arg, depth, 2)

            def element(doc: Mapping[str, Any]) -> Any:
                a, i = array(doc), index(doc)
                if _nullish(a) or _nullish(i):
                    return None
                if not isinstance(a, list) or not isinstance(i, int) or isinstance(i, bool):
                    raise ValidationError("$arrayElemAt needs an array and an integer index")
                return a[i] if -len(a) <= i < len(a) else MISSING

            return element
        if op == "$in":
            value, array = self.args(op, arg, depth, 2)

            def contains(doc: Mapping[str, Any]) -> bool:
                a = array(doc)
                if not isinstance(a, list):
                    raise ValidationError(
                        f"$in needs an array as its second argument, got {types_of(a)}"
                    )
                k = _key(value(doc))
                return any(_key(x) == k for x in a)

            return contains
        raise ValidationError(f"unknown expression operator {shown(op)}")


def _none_if_missing(value: Any) -> Any:
    return None if value is MISSING else value


def compile_expr(spec: Any) -> Expr:
    """Validate an expression and compile it into a function of a record."""
    return _Compiler().compile(spec)
