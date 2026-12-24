"""``F``: filters and sort keys as Python expressions (plan section 5).

::

    products.find((F.price < 100) & F.tags.contains("tech")).sort(-F.price)

``F.price`` is the field ``price``, and ``F.address.city`` the path
``address.city``. ``F["..."]`` takes any path: names that are not Python
identifiers, or that a :class:`Field` method already has (``F["log.exists"]``).

Comparing a field gives a :class:`Condition`, which every method that takes a
filter accepts. The other side is always a value: outside input can be put
there as it is, and never becomes an operator.

Conditions combine with ``&``, ``|`` and ``~``, each side in parentheses.
Python does not let a library define ``and``, ``or``, ``not``, ``in`` or
``1 < F.n < 5``: they would silently drop a condition, so they raise
``TypeError``.

A condition is only a shorter way to write a filter dict. The rest of the
library sees the dict, with its operators marked as trusted and its operands as
literals (``operators.py``), so a condition and the dict it stands for are
planned and run the same way.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from decimal import Decimal
from typing import Any, NoReturn
from uuid import UUID

from ..errors import ValidationError
from .operators import Literal, Trusted, marked
from .paths import split_path

__all__ = ["Condition", "Descending", "F", "Field"]


class Condition:
    """A filter built with ``F``. ``spec`` is the same filter as a dict."""

    __slots__ = ("spec",)

    def __init__(self, spec: Mapping[str, Any]) -> None:
        self.spec = spec

    def __and__(self, other: Condition) -> Condition:
        if not isinstance(other, Condition):
            return NotImplemented
        return Condition({"$and": [*self._parts("$and"), *other._parts("$and")]})

    def __or__(self, other: Condition) -> Condition:
        if not isinstance(other, Condition):
            return NotImplemented
        return Condition({"$or": [*self._parts("$or"), *other._parts("$or")]})

    def __invert__(self) -> Condition:
        return Condition({"$nor": [self.spec]})

    def __bool__(self) -> NoReturn:
        raise TypeError(
            "a condition built with F is not true or false by itself. Combine conditions with "
            "&, | and ~ (each side in parentheses) instead of and, or and not; write "
            "1 < F.n < 5 as (F.n > 1) & (F.n < 5), and use .in_() instead of in"
        )

    def __repr__(self) -> str:
        return f"<Condition {_outline(self.spec)}>"

    def _parts(self, op: str) -> list[Any]:
        """The conditions ``op`` combines here, or just this one. So ``a & b & c``
        is one list of three: a long chain does not nest deeply."""
        if len(self.spec) == 1 and op in self.spec:
            return list(self.spec[op])
        return [self.spec]


def _outline(value: Any) -> str:
    """A filter's shape without its operands, which may be personal data or secrets."""
    if isinstance(value, Condition):
        value = value.spec
    elif isinstance(value, Trusted):
        value = value.operators
    if isinstance(value, Mapping):
        return "{" + ", ".join(f"{k!r}: {_outline(v)}" for k, v in value.items()) + "}"
    if isinstance(value, list) and all(isinstance(v, (Condition, Mapping)) for v in value):
        return "[" + ", ".join(map(_outline, value)) + "]"
    return "..."


class Descending:
    """``-F.price``: a sort key, highest first."""

    __slots__ = ("field",)

    def __init__(self, field: Field) -> None:
        self.field = field

    def __repr__(self) -> str:
        return f"-{self.field!r}"


class Field:
    """A field of a record, to compare or sort by. ``str(field)`` is its path.

    Any other attribute is a field inside this one: ``F.address.city``.
    """

    # Two underscores, so Python renames it: F.a.path and F.a._path stay fields.
    __slots__ = ("__path",)

    __iter__ = None  # or Python would iterate F.a[0], F.a[1], ... for ever

    def __init__(self, path: str) -> None:
        split_path(path)  # validates it
        self.__path = path

    def __getattr__(self, name: str) -> Field:
        # Python looks up special names (copy, pickle...): those are not fields.
        if name.startswith(("__", "_Field__")):
            raise AttributeError(name)
        return Field(f"{self.__path}.{name}")

    def __getitem__(self, key: str | int) -> Field:
        """``F.address["city"]``, or an array element: ``F.items[0]``."""
        if isinstance(key, bool) or not isinstance(key, (str, int)) or key == "":
            raise ValidationError("F.field[...] takes a field name or an array position")
        if isinstance(key, int) and key < 0:
            raise ValidationError("an array position in F.field[...] must not be negative")
        return Field(f"{self.__path}.{key}")

    # --- comparisons ------------------------------------------------------------------

    def __eq__(self, value: object) -> Condition:  # type: ignore[override]
        """Equal, or an array with an equal element. ``None`` also matches a missing field."""
        return Condition({self.__path: _operand(value)})

    def __ne__(self, value: object) -> Condition:  # type: ignore[override]
        return self.__is("$ne", value)

    def __lt__(self, value: Any) -> Condition:
        return self.__is("$lt", value)

    def __le__(self, value: Any) -> Condition:
        return self.__is("$lte", value)

    def __gt__(self, value: Any) -> Condition:
        return self.__is("$gt", value)

    def __ge__(self, value: Any) -> Condition:
        return self.__is("$gte", value)

    def in_(self, values: Iterable[Any]) -> Condition:
        """Equal to one of ``values``."""
        return Condition({self.__path: marked({"$in": _values("in_", values)})})

    def not_in(self, values: Iterable[Any]) -> Condition:
        """Equal to none of ``values``, or missing."""
        return Condition({self.__path: marked({"$nin": _values("not_in", values)})})

    def contains(self, value: Any) -> Condition:
        """An array with an element equal to ``value``. (Not a text search: see ``matches``.)"""
        operand = _operand(value)
        # $in lets the planner use an index on the field; $elemMatch leaves out
        # a field that is not an array but equals the value itself.
        contains = {"$in": [operand], "$elemMatch": marked({"$eq": operand})}
        return Condition({self.__path: marked(contains)})

    def exists(self, present: bool = True) -> Condition:
        """The record has this field, even if it is ``None`` (``exists(False)``: it has not)."""
        if not isinstance(present, bool):
            raise ValidationError("exists() takes True or False")
        return Condition({self.__path: marked({"$exists": present})})

    def matches(self, pattern: str | re.Pattern[str], flags: str = "") -> Condition:
        """Text that the regular expression ``pattern`` matches anywhere.

        ``flags``: ``i`` ignore case, ``m`` multi-line, ``s`` dot matches
        newline, ``x`` verbose. Matching takes linear time, so no pattern can
        freeze a query. To look for outside input as plain text, escape it:
        ``F.name.matches(re.escape(text))``.
        """
        if isinstance(pattern, re.Pattern) and not flags:
            return Condition({self.__path: pattern})
        return Condition({self.__path: marked({"$regex": pattern, "$options": flags})})

    def elem_match(self, condition: Condition | Mapping[str, Any] | Trusted) -> Condition:
        """An array with one element that meets the whole ``condition``.

        For an array of dicts, a filter on their fields:
        ``F.items.elem_match((F.sku == "x") & (F.qty > 1))``. For an array of
        values, operators: ``F.scores.elem_match(trusted({"$gte": 80, "$lt": 90}))``.
        """
        return Condition({self.__path: marked({"$elemMatch": condition})})

    def __is(self, op: str, value: object) -> Condition:
        return Condition({self.__path: marked({op: _operand(value)})})

    # --- the rest ---------------------------------------------------------------------

    def __neg__(self) -> Descending:
        return Descending(self)

    def __bool__(self) -> NoReturn:
        raise TypeError(f"{self!r} is a field, not true or false: compare it, e.g. {self!r} == 1")

    def __contains__(self, value: object) -> NoReturn:
        raise TypeError(f"use {self!r}.contains(value) instead of value in {self!r}")

    def __str__(self) -> str:
        return self.__path

    def __repr__(self) -> str:
        parts = self.__path.split(".")
        if all(part.isidentifier() for part in parts):
            return f"F.{self.__path}"
        return f"F[{self.__path!r}]"


#: Values that are nothing but themselves.
_SIMPLE = frozenset({str, int, float, bool, type(None), bytes, Decimal, UUID, date, datetime})


def _operand(value: object) -> Literal:
    if type(value) in _SIMPLE:
        return Literal(value)
    if isinstance(value, (Field, Fields, Condition, Descending)):
        raise ValidationError("F compares a field with a value, not with another field")
    if isinstance(value, Trusted):
        raise ValidationError("F writes the operators itself: compare with a plain value")
    if isinstance(value, re.Pattern):
        raise ValidationError("use .matches(pattern) to compare with a regular expression")
    return Literal(value)


def _values(method: str, values: object) -> list[Literal]:
    if isinstance(values, (str, bytes, bytearray, Mapping)) or not isinstance(values, Iterable):
        # A str would otherwise be taken apart into its characters.
        raise ValidationError(f"{method}() takes a list of values, got {type(values).__name__}")
    return [_operand(value) for value in values]


class Fields:
    """The type of ``F``: every attribute is a :class:`Field`."""

    __slots__ = ()

    __iter__ = None

    def __getattr__(self, name: str) -> Field:
        if name.startswith("__"):
            raise AttributeError(name)
        return Field(name)

    def __getitem__(self, path: str) -> Field:
        return Field(path)

    def __repr__(self) -> str:
        return "F"


F = Fields()
