"""Update operators (plan section 6.3).

Supported: ``$set $unset $inc $mul $min $max $rename $currentDate $setOnInsert``
and the array operators ``$push`` (with ``$each``, ``$position``, ``$slice``),
``$addToSet`` (with ``$each``), ``$pull`` and ``$pop``.

``compile_update`` validates the whole update once and returns a function that
applies it to a decoded record in place. An update may also be written in a
t-string (``text.py``): several dicts of operators, applied one after another.

The update operators themselves are structure that the application writes. But
``$push``, ``$addToSet`` and ``$pull`` take a value that may also be a dict of
operators (``$each``, or a condition). There ``strict_values``, the default,
refuses operators in a plain dict, as in filters: see ``operators.py``.
"""

from __future__ import annotations

import datetime as _dt
import uuid
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from collections.abc import Set as AbstractSet
from decimal import Decimal
from typing import Any

from .._config import Config
from .._keys import encode_key
from ..errors import ResourceLimitExceeded, ValidationError, shown, types_of
from .filter import compile_filter, element_filter
from .operators import Trusted, operators_in, unwrap
from .paths import DICT, position, split_path
from .text import Template, changes, refuse_text
from .totals import in_one_kind, is_number

__all__ = ["Steps", "Updater", "compile_update", "key_stays", "own_copy"]

_OPERATORS = frozenset(
    {
        "$set",
        "$unset",
        "$inc",
        "$mul",
        "$min",
        "$max",
        "$rename",
        "$currentDate",
        "$setOnInsert",
        "$push",
        "$addToSet",
        "$pull",
        "$pop",
    }
)

_Step = Callable[[dict[str, Any], bool], None]


class Updater:
    """``updater(doc, is_insert)`` mutates ``doc`` in place."""

    __slots__ = ("fields", "steps")

    def __init__(self, steps: Sequence[_Step], fields: AbstractSet[str]) -> None:
        self.steps = steps
        #: The fields that it can change in a record that exists, or in whose value it
        #: can change something.
        self.fields = fields

    def __call__(self, doc: dict[str, Any], is_insert: bool) -> None:
        for step in self.steps:
            step(doc, is_insert)


_DEFAULTS = Config()
#: For ``isinstance()``: a ``MutableMapping`` (see ``paths.DICT``).
_FIELDS = (dict, MutableMapping)
#: Empty positions that writing past the end of an array may add.
MAX_PADDING = 1_000


def _shown(parts: tuple[str, ...]) -> str:
    return shown(".".join(parts))


def key_stays(key: str) -> str:
    """What the error says when something would change the key of a record."""
    return (
        f"{shown(key)} is the key of a record and cannot change: add a new record and delete the "
        "old one"
    )


def _arith(a: Any, b: Any, op: str) -> Any:
    try:
        a, b = in_one_kind(a, b)
        return a + b if op == "$inc" else a * b
    except ArithmeticError:  # such as a Decimal past its largest exponent
        raise ValidationError(f"the result of {op} is out of range") from None


class Steps(list[dict[str, Any]]):
    """Several updates, each a dict of operators, to be applied one after another."""

    __slots__ = ()


#: The deepest that a record can be nested (the most that ``max_nesting_depth``
#: can be).
DEEPEST = 500


def check_depth(depth: int) -> None:
    """For what goes through a value before it is stored. A list can hold itself,
    and then going on would never end."""
    if depth > DEEPEST:
        raise ResourceLimitExceeded(f"a value is nested more than {DEEPEST} levels deep")


#: Nothing in a value of one of these types can change, so it needs no copy.
_FIXED = frozenset(
    {str, int, float, bool, type(None), bytes, Decimal, _dt.datetime, _dt.date, uuid.UUID}
)


def own_copy(value: Any, depth: int = 0) -> Any:
    """``value`` as a record has it once it is stored: its lists and dicts are
    its own, and a tuple is a list."""
    if type(value) in _FIXED:
        return value
    if isinstance(value, (list, tuple)):
        check_depth(depth)
        return [item if type(item) in _FIXED else own_copy(item, depth + 1) for item in value]
    if isinstance(value, DICT):
        check_depth(depth)
        return {
            name: item if type(item) in _FIXED else own_copy(item, depth + 1)
            for name, item in value.items()
        }
    return bytes(value) if isinstance(value, (bytearray, memoryview)) else value


def _as_it_is(value: Any) -> Any:
    return value


def compile_update(spec: Any, config: Config = _DEFAULTS, key: str = "_id") -> Updater:
    """``key``: the field that identifies a record of the collection. No update
    can change it."""
    if isinstance(spec, (Template, Steps)):
        steps = changes(spec) if isinstance(spec, Template) else spec
        if len(steps) == 1:
            return _compile(steps[0], config, key)
        # A later step may change what an earlier one put into the record, and
        # that value is also the next record's, and the next call's.
        updaters = [_compile(step, config, key, own_copy) for step in steps]
        every = [step for updater in updaters for step in updater.steps]
        return Updater(every, {name for updater in updaters for name in updater.fields})
    if isinstance(spec, str):
        raise refuse_text("a change", 't"price *= {factor}"')
    return _compile(spec, config, key)


def _compile(spec: Any, config: Config, key: str, own: Callable[[Any], Any] = _as_it_is) -> Updater:
    """``own`` makes what the record gets out of a value of the update."""
    if (type(spec) is not dict and not isinstance(spec, Mapping)) or not spec:
        raise ValidationError(
            "an update must be a non-empty dict of operators, e.g. {'$set': {...}}"
        )
    for op in spec:
        if op in _OPERATORS:
            continue
        if isinstance(op, str) and op.startswith("$"):
            raise ValidationError(f"unknown update operator {shown(op)}")
        raise ValidationError(
            f"update key {shown(op)} is not an operator; use {{'$set': ...}}, or replace_one() "
            "to replace a whole record"
        )

    steps: list[_Step] = []
    fields: set[str] = set()
    #: The paths so far, as a tree of their parts. A path ends where there is ``None``.
    claimed: dict[str, Any] = {}

    def claim(path: Any, only_insert: bool = False) -> tuple[str, ...]:
        parts = split_path(path)
        if parts[0] == key:
            raise ValidationError(key_stays(key))
        if not only_insert:
            fields.add(parts[0])
        if len(parts) == 1 and parts[0] not in claimed:
            claimed[parts[0]] = None
            return parts
        node = claimed
        for n, part in enumerate(parts, 1):
            last = n == len(parts)
            if part not in node:
                node[part] = None if last else {}
            elif last or node[part] is None:  # one is the other, or lies in it
                other, inner = parts[:n], node[part]
                while inner:
                    name, inner = next(iter(inner.items()))
                    other += (name,)
                raise ValidationError(
                    f"conflicting update paths {_shown(other)} and {_shown(parts)}"
                )
            node = node[part]
        return parts

    for op, args in spec.items():
        if (type(args) is not dict and not isinstance(args, Mapping)) or not args:
            raise ValidationError(f"{op} needs a non-empty dict of field paths")
        for path, arg in args.items():
            parts = claim(path, op == "$setOnInsert")
            steps.append(_compile_step(op, parts, arg, config, claim, own))
    return Updater(steps, fields)


def _compile_step(
    op: str,
    parts: tuple[str, ...],
    arg: Any,
    config: Config,
    claim: Callable[[Any], tuple[str, ...]],
    own: Callable[[Any], Any],
) -> _Step:
    # These three read operators in their operand, so they look at it as it
    # was given: a literal() there must not turn back into operators.
    if op in ("$push", "$addToSet"):
        return _compile_push(op, parts, arg, config.strict_values, own)
    if op == "$pull":
        return _compile_pull(parts, arg, config)
    if isinstance(arg, Trusted) and op != "$currentDate":
        raise ValidationError(f"{op} takes a value, not operators: remove trusted()")
    arg = arg.operators if isinstance(arg, Trusted) else unwrap(arg)
    if op in ("$set", "$setOnInsert"):
        only_insert = op == "$setOnInsert"

        def set_(doc: dict[str, Any], is_insert: bool) -> None:
            if is_insert or not only_insert:
                _set(doc, parts, own(arg))

        return set_
    if op == "$unset":
        return lambda doc, _: _unset(doc, parts)
    if op in ("$inc", "$mul"):
        if not is_number(arg):
            raise ValidationError(f"{op} needs a number, got {types_of(arg)}")
        first = arg if op == "$inc" else (type(arg) if type(arg) in (float, Decimal) else int)(0)

        def arith(doc: dict[str, Any], _: bool) -> None:
            found, current = _get(doc, parts)
            if not found:
                _set(doc, parts, first)
            elif is_number(current):
                _set(doc, parts, _arith(current, arg, op))
            else:
                raise ValidationError(f"{op} on non-number field {_shown(parts)}")

        return arith
    if op in ("$min", "$max"):
        target = encode_key(arg, config.naive_datetime)

        def minmax(doc: dict[str, Any], _: bool) -> None:
            found, current = _get(doc, parts)
            if not found:
                _set(doc, parts, own(arg))
                return
            ck = encode_key(current, "utc")
            if (op == "$min" and target < ck) or (op == "$max" and target > ck):
                _set(doc, parts, own(arg))

        return minmax
    if op == "$rename":
        new_parts = claim(arg)

        def rename(doc: dict[str, Any], _: bool) -> None:
            found, value = _get(doc, parts)
            if found:
                _unset(doc, parts)
                _set(doc, new_parts, value)

        return rename
    if op == "$currentDate":
        if arg is not True and arg != {"$type": "datetime"}:
            raise ValidationError("$currentDate needs true or {'$type': 'datetime'}")
        return lambda doc, _: _set(doc, parts, _dt.datetime.now(_dt.UTC))
    # $pop
    if arg not in (1, -1) or isinstance(arg, bool):
        raise ValidationError("$pop needs 1 (remove last) or -1 (remove first)")

    def pop(doc: dict[str, Any], _: bool) -> None:
        found, current = _get(doc, parts)
        if not found:
            return
        if not isinstance(current, list):
            raise ValidationError(f"$pop on non-list field {_shown(parts)}")
        if current:
            current.pop(-1 if arg == 1 else 0)

    return pop


def _compile_push(
    op: str, parts: tuple[str, ...], arg: Any, strict: bool, own: Callable[[Any], Any]
) -> _Step:
    position: int | None = None
    slice_: int | None = None
    modifiers = operators_in(arg, strict, f"{op} on", parts)
    if modifiers is None:
        items = [unwrap(arg)]
    else:
        extra = set(modifiers) - ({"$each", "$position", "$slice"} if op == "$push" else {"$each"})
        if extra:
            raise ValidationError(f"unsupported {op} modifiers: {', '.join(map(shown, extra))}")
        each = unwrap(modifiers.get("$each"))
        if not isinstance(each, (list, tuple)):
            raise ValidationError("$each needs a list")
        items = [unwrap(item) for item in each]
        position = unwrap(modifiers.get("$position"))
        slice_ = unwrap(modifiers.get("$slice"))
        for name, value in (("$position", position), ("$slice", slice_)):
            if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
                raise ValidationError(f"{name} needs an int")

    def push(doc: dict[str, Any], _: bool) -> None:
        found, current = _get(doc, parts)
        if not found:
            current = []
        elif not isinstance(current, list):
            raise ValidationError(f"{op} on non-list field {_shown(parts)}")
        else:
            current = list(current)
        if op == "$addToSet":
            present = {encode_key(v, "utc") for v in current}
            for item in items:
                key = encode_key(item, "utc")
                if key not in present:
                    present.add(key)
                    current.append(own(item))
        else:
            if position is None:
                current.extend(map(own, items))
            else:
                current[position:position] = map(own, items)
            if slice_ is not None:
                current = current[slice_:] if slice_ < 0 else current[:slice_]
        _set(doc, parts, current)

    return push


def _compile_pull(parts: tuple[str, ...], arg: Any, config: Config) -> _Step:
    ops = operators_in(arg, config.strict_values, "$pull on", parts)
    spec = element_filter(arg)
    if spec is not None:  # a filter on the fields of each element
        sub = compile_filter(spec, config)

        def matches(element: Any) -> bool:
            return isinstance(element, Mapping) and sub(element)
    elif ops is not None:  # operators on the element itself
        cond = compile_filter({"e": Trusted(ops)}, config)

        def matches(element: Any) -> bool:
            return cond({"e": element})
    else:
        target = encode_key(unwrap(arg), config.naive_datetime)

        def matches(element: Any) -> bool:
            return encode_key(element, "utc") == target

    def pull(doc: dict[str, Any], _: bool) -> None:
        found, current = _get(doc, parts)
        if not found:
            return
        if not isinstance(current, list):
            raise ValidationError(f"$pull on non-list field {_shown(parts)}")
        _set(doc, parts, [e for e in current if not matches(e)])

    return pull


# --- path helpers -----------------------------------------------------------


def _get(doc: Any, parts: tuple[str, ...]) -> tuple[bool, Any]:
    value = doc
    for part in parts:
        if isinstance(value, DICT) and part in value:
            value = value[part]
        elif (
            isinstance(value, list) and (index := position(part)) is not None and index < len(value)
        ):
            value = value[index]
        else:
            return False, None
    return True, value


def _set(doc: dict[str, Any], parts: tuple[str, ...], value: Any) -> None:
    container: Any = doc
    for i, part in enumerate(parts[:-1]):
        nxt: Any
        if isinstance(container, _FIELDS):
            nxt = container.get(part)
            if nxt is None:
                nxt = container[part] = {}
        elif isinstance(container, list) and (index := position(part)) is not None:
            _pad(container, index, parts)
            nxt = container[index]
            if nxt is None:
                nxt = container[index] = {}
        else:
            raise _blocked(container, parts, i)
        container = nxt
    last = parts[-1]
    if isinstance(container, _FIELDS):
        container[last] = value
    elif isinstance(container, list) and (index := position(last)) is not None:
        _pad(container, index, parts)
        container[index] = value
    else:
        raise _blocked(container, parts, len(parts) - 1)


def _unset(doc: dict[str, Any], parts: tuple[str, ...]) -> None:
    found, container = _get(doc, parts[:-1]) if len(parts) > 1 else (True, doc)
    if not found:
        return
    last = parts[-1]
    if isinstance(container, _FIELDS):
        container.pop(last, None)
    elif (
        isinstance(container, list)
        and (index := position(last)) is not None
        and index < len(container)
    ):
        container[index] = None  # keeps the positions of the other elements


def _pad(array: list[Any], index: int, parts: tuple[str, ...]) -> None:
    """Make ``array`` long enough to have a position ``index``."""
    missing = index + 1 - len(array)
    if missing > MAX_PADDING + 1:
        raise ResourceLimitExceeded(
            f"{_shown(parts)} is too far past the end of the array: an update may add at "
            f"most {MAX_PADDING} empty positions"
        )
    array.extend([None] * missing)


def _blocked(container: Any, parts: tuple[str, ...], i: int) -> ValidationError:
    """Why ``container``, at ``parts[:i]``, has no place for the next part."""
    if isinstance(container, list):
        why = f"is a list, and {shown(parts[i])} is no position in it"
    else:
        why = "is not a dict or list"
    return ValidationError(f"cannot update {_shown(parts)}: {_shown(parts[:i])} {why}")
