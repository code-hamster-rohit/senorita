"""Which values are operators, and who may write them (plan section 8.12).

A filter holds two kinds of dict: data, compared as it is, and operators such
as ``{"$gt": 18}``. Nothing in the dict itself says whether the application
wrote it or a client sent it. Given ``find({"user": name, "password": pw})``,
a client that sends ``{"$ne": ""}`` as the password would be let in without
knowing it: operator injection, the NoSQL form of SQL injection.

So with ``strict_values``, the default, a plain dict is never read as
operators. Code that means operators says so:

* ``F.age > 18`` builds the condition (see ``builder.py``);
* ``trusted({"$gt": 18})`` marks one dict of operators.

``literal(value)`` is the opposite mark, in strict mode or not: the value is
data, whatever it looks like.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from ..errors import ValidationError, shown

__all__ = ["Literal", "Trusted", "is_operator", "literal", "operators_in", "trusted", "unwrap"]


class Literal:
    """A value that is only ever data, never read as operators or expressions.

    Use it for outside input: ``find({"password": literal(user_input)})``
    cannot be turned into ``{"$ne": ""}`` by an attacker (operator injection),
    and ``{"$addFields": {"note": literal(user_input)}}`` stays text even if it
    says ``"$password"``.
    """

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value: Any = value.value if isinstance(value, Literal) else value

    def __repr__(self) -> str:
        return "literal(...)"  # the value may be personal data or a secret


def literal(value: Any) -> Literal:
    """Mark ``value`` as plain data (see :class:`Literal`)."""
    return Literal(value)


def unwrap(value: Any) -> Any:
    """The value inside a :class:`Literal`; any other value as it is."""
    return value.value if isinstance(value, Literal) else value


class Trusted:
    """One dict of operators that the application's own code wrote.

    It covers the operators of that dict and nothing inside it: a value stays
    a value, and another dict of operators further in needs its own mark::

        {"items": trusted({"$elemMatch": {"sku": sku, "qty": trusted({"$gt": 1})}})}

    So ``sku`` may still be outside input here. For the same reason a whole
    filter cannot be marked.
    """

    __slots__ = ("operators",)

    def __init__(self, operators: Mapping[str, Any]) -> None:
        if (
            not isinstance(operators, Mapping)
            or not operators
            or not all(map(is_operator, operators))
        ):
            raise ValidationError(
                "trusted() marks one dict of operators, e.g. {'age': trusted({'$gt': 18})}; it "
                "does not take a whole filter, because every value in it would be trusted too"
            )
        self.operators: Mapping[str, Any] = dict(operators)

    def __repr__(self) -> str:
        # The operands may be personal data or secrets: leave them out.
        return f"trusted({{{', '.join(f'{op!r}: ...' for op in self.operators)}}})"


def marked(operators: dict[str, Any]) -> Trusted:
    """A :class:`Trusted` of operators that this library wrote itself: there is
    nothing to check. Nobody else keeps the dict."""
    made = object.__new__(Trusted)
    made.operators = operators
    return made


def trusted(operators: Mapping[str, Any]) -> Trusted:
    """Mark one dict of operators as written by your code (see :class:`Trusted`).

    Never pass it a dict that came from outside: that is what it vouches for.
    """
    return operators if isinstance(operators, Trusted) else Trusted(operators)


def is_operator(name: object) -> bool:
    return isinstance(name, str) and name.startswith("$")


def operators_in(
    value: Any, strict: bool = False, position: str = "field", path: Sequence[str] = ()
) -> Mapping[str, Any] | None:
    """The operators ``value`` holds, or ``None`` when it is data.

    Operators are a :class:`Trusted`, or a plain dict such as ``{"$gt": 1}``.
    With ``strict`` the plain dict is refused: it may be outside input.
    ``position`` and ``path`` say where the value stood, for the error.
    """
    if isinstance(value, Trusted):
        return value.operators
    if not isinstance(value, Mapping):
        return None
    names = [name for name in value if is_operator(name)]
    if not names:
        return None
    where = f"{position} {shown('.'.join(path))}"
    if len(names) < len(value):
        raise ValidationError(f"{where}: cannot mix operators and field names in one dict")
    if strict:
        raise ValidationError(
            f"{where}: the operator {shown(names[0])} is refused in a plain dict, which may be "
            "outside input. If your code wrote it, use a t-string, F or trusted({...}). If it is "
            "input, check its type or wrap it in literal(). (strict_values = false accepts plain "
            "operators.)"
        )
    return value
