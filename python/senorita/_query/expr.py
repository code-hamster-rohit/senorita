"""Aggregation expressions (plan section 8.11).

An expression is compiled once into a function of a record:

* ``"$a.b"``: a field value; a path that crosses an array yields an array
* ``"$$ROOT"``: the whole record; ``"$$ROOT.a"`` is ``"$a"``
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

A result may be a part of the record, or of the expression. Who puts it into a
record makes a copy (``update.own_copy``).

``described`` says the same to ``senorita._core.Grouper``, which computes on stored
records without decoding them, for most expressions. The functions here are the
reference: a grouper leaves to them what it does not know.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import Any

from .._codec import check_field_name
from .._keys import encode_key
from ..errors import ValidationError, shown, types_of
from .builder import Condition, Field
from .operators import Literal, Trusted, unwrap
from .paths import DICT, split_path
from .text import Template
from .totals import in_one_kind, is_number

__all__ = [
    "MISSING",
    "Described",
    "Expr",
    "NotDescribed",
    "compile_expr",
    "described",
    "fields_of",
    "is_missing",
    "truthy",
]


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
    return bool(value) if is_number(value) else True


def _nullish(value: Any) -> bool:
    return value is None or value is MISSING


def _parts(path: str) -> tuple[str, ...]:
    """The names in ``"$a.b"`` without its ``$``: none for the whole record."""
    if path in ("$ROOT", "$CURRENT"):
        return ()
    path = path.removeprefix("$ROOT.").removeprefix("$CURRENT.")
    if path.startswith("$"):
        raise ValidationError(f"unknown variable ${path}; supported: $$ROOT, $$CURRENT")
    return split_path(path)


def _field(path: str) -> Expr:
    parts = _parts(path)
    return (lambda doc: _walk(doc, parts)) if parts else (lambda doc: doc)


def _walk(value: Any, parts: tuple[str, ...]) -> Any:
    """MongoDB expression paths: crossing an array maps over its elements
    (skipping those without the field) and always yields an array."""
    if not parts:
        return value
    if isinstance(value, DICT):
        return _walk(value[parts[0]], parts[1:]) if parts[0] in value else MISSING
    if isinstance(value, list):
        out = []
        for element in value:
            if isinstance(element, (list, *DICT)):
                found = _walk(element, parts)
                if found is not MISSING:
                    out.append(found)
        return out
    return MISSING


def _key(value: Any) -> bytes:
    return encode_key(None if value is MISSING else value, "utc")


def _constant(value: Any) -> Expr:
    return lambda doc: value


def _binary(op: str, a: Any, b: Any) -> Any:
    """``$subtract``, ``$divide`` or ``$mod`` of two numbers."""
    a, b = in_one_kind(a, b)
    if op == "$subtract":
        return a - b
    if b == 0:
        raise ValidationError(f"{op} by zero")
    if op == "$divide":
        return a / b
    if isinstance(a, Decimal):
        return a % b
    # The sign is that of a, as in MongoDB and for decimals. In Python, it is b's.
    rest = abs(a) % abs(b)
    return -rest if a < 0 else rest


class _Compiler:
    def compile(self, spec: Any, depth: int = 0) -> Expr:
        if depth > _MAX_DEPTH:
            raise ValidationError("expression is nested too deeply")
        if isinstance(spec, str):
            if spec.startswith("$"):
                return _field(spec[1:])
            return _constant(spec)
        if isinstance(spec, (list, tuple)):
            items = [self.compile(item, depth + 1) for item in spec]
            return lambda doc: [_none_if_missing(item(doc)) for item in items]
        if isinstance(spec, Mapping):
            keys = list(spec)
            if len(keys) == 1 and isinstance(keys[0], str) and keys[0].startswith("$"):
                return self.operator(keys[0], spec[keys[0]], depth)
            if any(isinstance(k, str) and k.startswith("$") for k in keys):
                found = ", ".join(shown(k) for k in keys[:5])
                raise ValidationError(f"an operator must be the only key in its dict: {found}")
            for key in keys:
                check_field_name(key)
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
        if isinstance(spec, (Field, Condition, Trusted, Template)):
            raise ValidationError(
                "F, t-strings and trusted() are for filters: in an expression, write a field as "
                "'$name' and an operator as a plain dict"
            )
        return _constant(spec)  # numbers, None, booleans, dates, ...

    def args(self, op: str, arg: Any, depth: int, count: int | None = None) -> list[Expr]:
        items = arg if isinstance(arg, (list, tuple)) else [arg]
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
                if not all(is_number(v) for v in values):
                    raise ValidationError(f"{op} needs numbers, got {types_of(*values)}")
                total: Any = 0 if op == "$add" else 1
                try:
                    for v in values:
                        total, v = in_one_kind(total, v)
                        total = total + v if op == "$add" else total * v
                except ArithmeticError:
                    raise ValidationError(f"the result of {op} is out of range") from None
                return total

            return fold
        if op in ("$subtract", "$divide", "$mod"):
            left, right = self.args(op, arg, depth, 2)

            def binary(doc: Mapping[str, Any]) -> Any:
                a, b = left(doc), right(doc)
                if _nullish(a) or _nullish(b):
                    return None
                if not (is_number(a) and is_number(b)):
                    raise ValidationError(f"{op} needs numbers, got {types_of(a, b)}")
                try:
                    return _binary(op, a, b)
                except ArithmeticError:  # too large for a float, or for a Decimal
                    raise ValidationError(f"the result of {op} is out of range") from None

            return binary
        if op == "$abs":
            (inner,) = self.args(op, arg, depth, 1)

            def absolute(doc: Mapping[str, Any]) -> Any:
                v = inner(doc)
                if _nullish(v):
                    return None
                if not is_number(v):
                    raise ValidationError(f"$abs needs a number, got {types_of(v)}")
                # abs() would round a Decimal to 28 digits.
                return v.copy_abs() if isinstance(v, Decimal) else abs(v)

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
                if isinstance(v, (Mapping, list, bytes)):
                    raise ValidationError(f"{op} needs text, got {types_of(v)}")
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


def fields_of(spec: Any) -> frozenset[str] | None:
    """The top-level fields that an expression (one that ``compile_expr`` accepts) looks
    at. ``None``: the whole record."""
    if isinstance(spec, str):
        if not spec.startswith("$"):
            return frozenset()
        parts = _parts(spec[1:])
        return frozenset(parts[:1]) if parts else None
    items: Any = ()
    if isinstance(spec, Mapping):
        items = () if "$literal" in spec else spec.values()
    elif isinstance(spec, (list, tuple)):
        items = spec
    found: frozenset[str] = frozenset()
    for item in items:
        fields = fields_of(item)
        if fields is None:
            return None
        found |= fields
    return found


Described = tuple[str, Any]
"""An expression for ``senorita._core.Grouper``: its kind or operator, and its parts."""

#: The operators that it knows.
_KNOWN = frozenset(
    {
        *("$add", "$subtract", "$multiply", "$divide", "$mod", "$abs"),
        *("$eq", "$ne", "$gt", "$gte", "$lt", "$lte"),
        *("$and", "$or", "$not", "$cond", "$ifNull", "$size"),
    }
)


class NotDescribed(Exception):
    """There is something in an expression that only Python knows."""


def described(spec: Any, unwound: tuple[str, ...] | None = None) -> Described:
    """``spec``, which ``compile_expr`` accepts, for ``senorita._core.Grouper``.
    ``unwound``: the path of a list that an ``$unwind`` before it has taken apart. Then
    this path leads to one of its elements."""
    if isinstance(spec, str) and spec.startswith("$"):
        parts = _parts(spec[1:])
        if unwound is not None:
            if parts[: len(unwound)] == unwound:
                return "element", parts[len(unwound) :]
            if parts == unwound[: len(parts)]:
                raise NotDescribed  # what the list is in, with one element in its place
        return ("field", parts) if parts else ("root", None)
    if isinstance(spec, (list, tuple)):
        return "list", [described(item, unwound) for item in spec]
    if isinstance(spec, Mapping):
        [name, *others] = spec or [""]
        if others or not name.startswith("$"):
            return "dict", [
                (_text(field), described(item, unwound)) for field, item in spec.items()
            ]
        arg = spec[name]
        if name == "$literal":
            return _constant_described(unwrap(arg))
        if name not in _KNOWN:
            raise NotDescribed
        if name == "$cond" and isinstance(arg, Mapping):
            arg = [arg["if"], arg["then"], arg["else"]]
        items = arg if isinstance(arg, (list, tuple)) else [arg]
        return name, [described(item, unwound) for item in items]
    return _constant_described(spec.value if isinstance(spec, Literal) else spec)


def _text(text: str) -> str:
    """``text``, if it is valid Unicode."""
    try:
        text.encode()
    except UnicodeEncodeError:
        raise NotDescribed from None
    return text


def _constant_described(value: Any) -> Described:
    if type(value) is str:
        _text(value)
    elif type(value) is int:
        if not -(2**63) <= value < 2**63:
            raise NotDescribed
    elif value is not None and type(value) not in (bool, float):
        raise NotDescribed
    return "constant", value
