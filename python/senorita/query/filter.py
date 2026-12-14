"""Filter compilation (readme section 8.10).

A filter dict is validated and compiled once into a predicate, then run on each
record. Supported:

* comparison: ``$eq $ne $gt $gte $lt $lte $in $nin``
* logical: ``$and $or $nor $not``
* element: ``$exists $type``
* array: ``$all $size $elemMatch``
* text: ``$regex`` (with ``$options``), or a compiled ``re.Pattern`` as the value.
  Matching runs in linear time on Rust's regex engine, so no pattern can freeze
  a query (no ReDoS); backreferences and look-around are not supported.

Comparisons use type bracketing: ``{"age": {"$gt": 5}}`` only matches numbers.
"""

from __future__ import annotations

import datetime as _dt
import re
import uuid
from collections.abc import Callable, Iterator, Mapping
from decimal import Decimal
from typing import Any

from ..codec import NaivePolicy
from ..errors import ResourceLimitExceeded, ValidationError
from ..keys import encode_key, type_class
from .paths import candidates, resolve, split_path

__all__ = ["Literal", "Predicate", "compile_filter", "literal"]

Predicate = Callable[[Mapping[str, Any]], bool]

_MAX_FILTER_DEPTH = 100
_MAX_IN_VALUES = 100_000
_LATER = {
    "$text": "a later milestone (full-text search)",
    "$near": "a later milestone (geospatial)",
    "$expr": "M2",
    "$mod": "M2",
}
_NEVER = {"$where", "$function", "$accumulator"}

_TYPE_CHECKS: dict[str, Callable[[Any], bool]] = {
    "null": lambda v: v is None,
    "bool": lambda v: isinstance(v, bool),
    "number": lambda v: isinstance(v, (int, float, Decimal)) and not isinstance(v, bool),
    "int": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "float": lambda v: isinstance(v, float),
    "decimal": lambda v: isinstance(v, Decimal),
    "string": lambda v: isinstance(v, str),
    "bytes": lambda v: isinstance(v, bytes),
    "list": lambda v: isinstance(v, list),
    "dict": lambda v: isinstance(v, Mapping),
    "datetime": lambda v: isinstance(v, _dt.datetime),
    "date": lambda v: isinstance(v, _dt.date) and not isinstance(v, _dt.datetime),
    "uuid": lambda v: isinstance(v, uuid.UUID),
}
# MongoDB's names for the same types. (MongoDB's "date" is a datetime, so it
# has no alias here: Senorita's "date" is a calendar date.)
_TYPE_CHECKS |= {
    "array": _TYPE_CHECKS["list"],
    "object": _TYPE_CHECKS["dict"],
    "double": _TYPE_CHECKS["float"],
    "long": _TYPE_CHECKS["int"],
    "binData": _TYPE_CHECKS["bytes"],
}


class Literal:
    """A value that is always compared for equality, never read as operators.

    Use it for untrusted input: ``find({"password": literal(user_input)})`` cannot
    be turned into ``{"$ne": ""}`` by an attacker (operator injection).
    """

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value

    def __repr__(self) -> str:
        return f"literal({self.value!r})"


def literal(value: Any) -> Literal:
    return Literal(value)


def compile_filter(spec: Mapping[str, Any] | None, *, naive: NaivePolicy = "reject") -> Predicate:
    """Validate ``spec`` and return a predicate over records."""
    if spec is None:
        return _always
    return _Compiler(naive).filter(spec, 0)


def _always(doc: Mapping[str, Any]) -> bool:
    return True


def _all_of(preds: list[Predicate]) -> Predicate:
    if not preds:
        return _always
    if len(preds) == 1:
        return preds[0]
    return lambda doc: all(p(doc) for p in preds)


def is_operator_dict(value: Any) -> bool:
    """True for ``{"$gt": 1, ...}``; raises when operators and fields are mixed."""
    if not isinstance(value, Mapping) or not value:
        return False
    flags = {isinstance(k, str) and k.startswith("$") for k in value}
    if flags == {True}:
        return True
    if flags == {True, False}:
        raise ValidationError(f"cannot mix operators and field names in {dict(value)!r}")
    return False


class _Compiler:
    def __init__(self, naive: NaivePolicy, *, traverse: bool = True) -> None:
        self.naive = naive
        # Values a comparison looks at: with ``traverse``, a field holding an
        # array also offers its elements (``{"a": 1}`` matches ``[1, 2]``).
        self.expand: Callable[[list[Any]], Iterator[Any]] = candidates if traverse else iter

    def key(self, value: Any) -> bytes:
        return encode_key(value, self.naive)

    def filter(self, spec: Any, depth: int) -> Predicate:
        if depth > _MAX_FILTER_DEPTH:
            raise ResourceLimitExceeded("filter is nested too deeply")
        if not isinstance(spec, Mapping):
            raise ValidationError(f"a filter must be a dict, got {type(spec).__name__}")
        preds: list[Predicate] = []
        for name, cond in spec.items():
            if not isinstance(name, str):
                raise ValidationError(f"filter keys must be str, got {name!r}")
            if name.startswith("$"):
                preds.append(self.logical(name, cond, depth))
            else:
                preds.append(self.field(split_path(name), cond, depth))
        return _all_of(preds)

    def logical(self, op: str, cond: Any, depth: int) -> Predicate:
        if op not in ("$and", "$or", "$nor"):
            raise self.unknown(op)
        if not isinstance(cond, (list, tuple)) or not cond:
            raise ValidationError(f"{op} needs a non-empty list of filters")
        subs = [self.filter(c, depth + 1) for c in cond]
        if op == "$and":
            return _all_of(subs)
        if op == "$or":
            return lambda doc: any(p(doc) for p in subs)
        return lambda doc: not any(p(doc) for p in subs)

    def unknown(self, op: str) -> ValidationError:
        if op in _NEVER:
            return ValidationError(f"{op} is not supported: Senorita never runs code in queries")
        if op in _LATER:
            return ValidationError(f"{op} is not available yet; planned for {_LATER[op]}")
        return ValidationError(f"unknown operator {op!r}")

    def field(self, parts: tuple[str, ...], cond: Any, depth: int) -> Predicate:
        if isinstance(cond, Literal):
            return self.eq(parts, cond.value)
        if isinstance(cond, re.Pattern):
            return self.regex(parts, compile_regex(cond))
        if is_operator_dict(cond):
            preds = []
            if "$regex" in cond:
                preds.append(self.regex(parts, compile_regex(cond["$regex"], cond.get("$options"))))
            elif "$options" in cond:
                raise ValidationError("$options needs a $regex next to it")
            preds += [
                self.operator(parts, op, arg, depth)
                for op, arg in cond.items()
                if op not in ("$regex", "$options")
            ]
            return _all_of(preds)
        return self.eq(parts, cond)

    def regex(self, parts: tuple[str, ...], pattern: Any) -> Predicate:
        """Strings (and string elements of arrays) the pattern matches anywhere."""
        is_match = pattern.is_match
        expand = self.expand
        return lambda doc: any(
            isinstance(c, str) and is_match(c) for c in expand(resolve(doc, parts))
        )

    def operator(self, parts: tuple[str, ...], op: str, arg: Any, depth: int) -> Predicate:
        if isinstance(arg, Literal):
            arg = arg.value
        if op == "$eq":
            return self.eq(parts, arg)
        if op == "$ne":
            eq = self.eq(parts, arg)
            return lambda doc: not eq(doc)
        if op in ("$in", "$nin"):
            pred = self.in_(parts, op, arg)
            return pred if op == "$in" else (lambda doc: not pred(doc))
        if op in ("$gt", "$gte", "$lt", "$lte"):
            return self.compare(parts, op, arg)
        if op == "$exists":
            if not isinstance(arg, (bool, int)):
                raise ValidationError("$exists needs true or false")
            want = bool(arg)
            return lambda doc: bool(resolve(doc, parts)) == want
        if op == "$type":
            return self.type_(parts, arg)
        if op == "$not":
            if not is_operator_dict(arg):
                raise ValidationError("$not needs an operator dict, e.g. {'$not': {'$gt': 5}}")
            inner = self.field(parts, arg, depth + 1)
            return lambda doc: not inner(doc)
        if op == "$all":
            if not isinstance(arg, (list, tuple)):
                raise ValidationError("$all needs a list")
            if not arg:
                return lambda doc: False
            subs = [self.eq(parts, value) for value in arg]
            return _all_of(subs)
        if op == "$size":
            if isinstance(arg, bool) or not isinstance(arg, int) or arg < 0:
                raise ValidationError("$size needs a non-negative int")
            return lambda doc: any(
                isinstance(v, list) and len(v) == arg for v in resolve(doc, parts)
            )
        if op == "$elemMatch":
            return self.elem_match(parts, arg, depth)
        raise self.unknown(op)

    def eq(self, parts: tuple[str, ...], target: Any) -> Predicate:
        tkey = self.key(target)
        match_missing = target is None
        expand = self.expand

        def pred(doc: Mapping[str, Any]) -> bool:
            values = resolve(doc, parts)
            if not values:
                return match_missing
            return any(encode_key(c, "utc") == tkey for c in expand(values))

        return pred

    def in_(self, parts: tuple[str, ...], op: str, arg: Any) -> Predicate:
        if not isinstance(arg, (list, tuple, set, frozenset)):
            raise ValidationError(f"{op} needs a list")
        if len(arg) > _MAX_IN_VALUES:
            raise ResourceLimitExceeded(f"{op} accepts at most {_MAX_IN_VALUES} values")
        tkeys = {self.key(v) for v in arg}
        match_missing = any(v is None for v in arg)
        expand = self.expand

        def pred(doc: Mapping[str, Any]) -> bool:
            values = resolve(doc, parts)
            if not values:
                return match_missing
            return any(encode_key(c, "utc") in tkeys for c in expand(values))

        return pred

    def compare(self, parts: tuple[str, ...], op: str, arg: Any) -> Predicate:
        tkey = self.key(arg)
        tclass = type_class(tkey)
        test: Callable[[bytes], bool] = {
            "$gt": lambda k: k > tkey,
            "$gte": lambda k: k >= tkey,
            "$lt": lambda k: k < tkey,
            "$lte": lambda k: k <= tkey,
        }[op]
        expand = self.expand

        def pred(doc: Mapping[str, Any]) -> bool:
            for c in expand(resolve(doc, parts)):
                k = encode_key(c, "utc")
                if type_class(k) == tclass and test(k):
                    return True
            return False

        return pred

    def type_(self, parts: tuple[str, ...], arg: Any) -> Predicate:
        names = list(arg) if isinstance(arg, (list, tuple)) else [arg]
        checks = []
        for name in names:
            check = _TYPE_CHECKS.get(name) if isinstance(name, str) else None
            if check is None:
                raise ValidationError(f"unknown $type {name!r}; use one of {sorted(_TYPE_CHECKS)}")
            checks.append(check)
        expand = self.expand
        return lambda doc: any(check(v) for v in expand(resolve(doc, parts)) for check in checks)

    def elem_match(self, parts: tuple[str, ...], arg: Any, depth: int) -> Predicate:
        if not isinstance(arg, Mapping) or not arg:
            raise ValidationError("$elemMatch needs a non-empty dict")
        if is_operator_dict(arg):
            # Each element is one value: an element that is itself an array
            # is not searched (MongoDB: [[1, 2]] has no element equal to 2).
            inner = _Compiler(self.naive, traverse=False).field(("e",), arg, depth + 1)

            def element_ok(element: Any) -> bool:
                return inner({"e": element})
        else:
            sub = self.filter(arg, depth + 1)

            def element_ok(element: Any) -> bool:
                return isinstance(element, Mapping) and sub(element)

        return lambda doc: any(
            isinstance(v, list) and any(element_ok(e) for e in v) for v in resolve(doc, parts)
        )


_PY_FLAGS = {re.IGNORECASE: "i", re.MULTILINE: "m", re.DOTALL: "s", re.VERBOSE: "x"}


def compile_regex(pattern: Any, options: Any = None) -> Any:
    """A linear-time ``senorita._core.Regex`` from a string or an ``re.Pattern``."""
    from .._core import Regex

    if isinstance(pattern, re.Pattern):
        if options is not None:
            raise ValidationError("$options cannot be combined with a compiled re.Pattern")
        flags = pattern.flags & ~re.UNICODE  # str patterns always carry UNICODE
        letters = "".join(letter for flag, letter in _PY_FLAGS.items() if flags & flag)
        if flags & ~sum(_PY_FLAGS):
            raise ValidationError(
                f"unsupported re flags in {pattern!r}; use IGNORECASE, MULTILINE, DOTALL, VERBOSE"
            )
        source = pattern.pattern
        if not isinstance(source, str):
            raise ValidationError("bytes patterns are not supported; use a str pattern")
        return Regex(source, letters)
    if not isinstance(pattern, str):
        raise ValidationError(f"$regex needs a string pattern, got {pattern!r}")
    if options is None:
        options = ""
    if not isinstance(options, str):
        raise ValidationError(f"$options must be a string such as 'i', got {options!r}")
    return Regex(pattern, options)
