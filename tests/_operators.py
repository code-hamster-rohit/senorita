"""Mark the operators in plain filters and updates as trusted.

Tests of what operators *mean* are written with plain dicts, which strict mode
(the default) refuses. ``mark()`` adds the ``trusted()`` marks that an
application would write, so each of those tests can run in both modes and
check that they agree.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from senorita._query import trusted

_LOGICAL = ("$and", "$or", "$nor")


def mark(spec: Any) -> Any:
    """The filter ``spec`` with every dict of operators in it marked."""
    if not isinstance(spec, Mapping):
        return spec
    return {
        name: [mark(sub) for sub in cond]
        if name in _LOGICAL and isinstance(cond, list)
        else _condition(cond)
        for name, cond in spec.items()
    }


def mark_update(spec: Any) -> Any:
    """The update ``spec`` with the operators in its values marked."""
    if not isinstance(spec, Mapping):
        return spec
    return {
        op: {path: _pull(arg) if op == "$pull" else _condition(arg) for path, arg in args.items()}
        if op in ("$push", "$addToSet", "$pull") and isinstance(args, Mapping)
        else args
        for op, args in spec.items()
    }


def _is_op(name: object) -> bool:
    return isinstance(name, str) and name.startswith("$")


def _condition(cond: Any) -> Any:
    if not isinstance(cond, Mapping) or not cond or not all(map(_is_op, cond)):
        return cond  # a value (or a mix, which is an error in both modes)
    return trusted({op: _operand(op, arg) for op, arg in cond.items()})


def _operand(op: str, arg: Any) -> Any:
    if op in ("$not", "$length"):
        return _condition(arg)
    return _pull(arg) if op == "$elemMatch" else arg


def _pull(arg: Any) -> Any:
    """A condition on array elements: a filter on their fields, or operators."""
    if isinstance(arg, Mapping) and not any(_is_op(k) and k not in _LOGICAL for k in arg):
        return mark(arg)
    return _condition(arg)
