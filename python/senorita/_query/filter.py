"""Filter compilation (plan section 8.10).

A filter dict is validated and compiled once into a predicate, then run on each
record. Supported:

* comparison: ``$eq $ne $gt $gte $lt $lte $in $nin``
* logical: ``$and $or $nor $not``
* element: ``$exists $type``
* array: ``$all $size $elemMatch``
* text: ``$regex`` (with ``$options``), or a compiled ``re.Pattern`` as the value.
  Matching runs in linear time on Rust's regex engine, so no pattern can freeze
  a query (no ReDoS); backreferences and look-around are not supported.
* as in Python: ``$contains`` (``value in field``: an element of a list, a part
  of a text or of bytes, a name in a dict), ``$length`` (``len(field)``: a
  number, or comparisons with numbers) and ``$truthy`` (whether ``bool(field)``
  is true; a missing field is not)

Comparisons use type bracketing: ``{"age": {"$gt": 5}}`` only matches numbers.

A filter may also be a :class:`~.builder.Condition` built with ``F``, or a
t-string (``text.py``). With ``strict_values``, the default, a plain dict of
operators is refused wherever a value could stand: see ``operators.py``.
``$and``, ``$or`` and ``$nor`` as keys of a filter are not: no value could stand
there.
"""

from __future__ import annotations

import datetime as _dt
import enum
import re
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from decimal import Decimal
from operator import ge, gt, le, lt
from typing import Any

from .. import _codec
from .._config import Config
from .._keys import encode_key, type_class
from ..errors import ResourceLimitExceeded, ValidationError, shown, types_of
from .builder import Condition, Field
from .operators import Literal, Trusted, operators_in, unwrap
from .paths import candidates, resolve, split_path
from .text import Template, condition, refuse_text

__all__ = [
    "Node",
    "Predicate",
    "always",
    "compile_filter",
    "compile_query",
    "element_filter",
    "filter_key",
    "filter_spec",
    "knows_something",
]

Predicate = Callable[[Mapping[str, Any]], bool]

_MAX_FILTER_DEPTH = 100
_DEFAULTS = Config()
_LOGICAL = ("$and", "$or", "$nor")
#: Operators whose operand may be operators itself: it is not a mere value.
_TAKE_OPERATORS = ("$not", "$elemMatch", "$length")
#: What ``$length`` may compare with.
_COMPARE = ("$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin")
_LATER = {"$text", "$near", "$expr", "$mod"}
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
#: The same for stored values: the type tags of the codec.
_TYPE_TAGS = {
    "null": bytes([_codec.T_NONE]),
    "bool": bytes([_codec.T_FALSE, _codec.T_TRUE]),
    "number": bytes([_codec.T_INT, _codec.T_BIGINT, _codec.T_FLOAT, _codec.T_DECIMAL]),
    "int": bytes([_codec.T_INT, _codec.T_BIGINT]),
    "float": bytes([_codec.T_FLOAT]),
    "decimal": bytes([_codec.T_DECIMAL]),
    "string": bytes([_codec.T_STR]),
    "bytes": bytes([_codec.T_BYTES]),
    "list": bytes([_codec.T_LIST]),
    "dict": bytes([_codec.T_DICT]),
    "datetime": bytes([_codec.T_DATETIME]),
    "date": bytes([_codec.T_DATE]),
    "uuid": bytes([_codec.T_UUID]),
}
# MongoDB's names for the same types. (MongoDB's "date" is a datetime, so it
# has no alias here: Senorita's "date" is a calendar date.)
for _theirs, _ours in {
    "array": "list",
    "object": "dict",
    "double": "float",
    "long": "int",
    "binData": "bytes",
}.items():
    _TYPE_CHECKS[_theirs] = _TYPE_CHECKS[_ours]
    _TYPE_TAGS[_theirs] = _TYPE_TAGS[_ours]


def filter_spec(filter: Any) -> Mapping[str, Any]:
    """``filter`` as a dict: a condition built with ``F``, or written in a
    t-string, is the dict it stands for."""
    if isinstance(filter, Condition):
        return filter.spec
    if isinstance(filter, Mapping):
        return filter
    if isinstance(filter, Template):
        return condition(filter).spec
    if isinstance(filter, str):
        raise refuse_text("a condition", 't"price < {limit}"')
    if isinstance(filter, Field):
        raise ValidationError(
            f"{filter!r} is a field, not a filter: compare it, e.g. {filter!r} == 1"
        )
    if isinstance(filter, Trusted):
        raise ValidationError(
            "a filter must be a dict of fields; trusted() marks the operators of one field, "
            "e.g. {'age': trusted({'$gt': 18})}"
        )
    raise ValidationError(f"a filter must be a dict or a condition, got {type(filter).__name__}")


# --- keys for the plan cache (M6 design, step 4) ------------------------------------------

#: Values that ``==`` tells apart as finely as anything can: two equal ones
#: compile to the same predicate, and are shown the same way.
_EXACT = frozenset({str, int, bool, bytes, type(None), uuid.UUID, _dt.date})
_LISTS = frozenset({list, tuple, set, frozenset})
#: A filter with more than this in its key is compiled every time: a long
#: list of values costs memory in the cache, and compiling it costs more than
#: the cache saves.
_MAX_KEY = 512


def filter_key(spec: Mapping[str, Any] | None) -> tuple[Any, ...] | None:
    """The plan cache's key of a filter (as ``filter_spec`` gives it).

    Two filters get the same key exactly when they are the same filter: the
    same fields and operators in the same order, holding the same values of
    the same types, which are shown the same way. A value that ``==`` does not
    pin down that far makes the key ``None``, and the filter is compiled every
    time: a float zero (its sign) or NaN, a ``Decimal`` (its exponent), a
    datetime in a zone other than UTC, a dict compared as a whole (the cache
    would keep the caller's dict), and objects of any other type.
    """
    if spec is None:
        return ()
    out: list[Any] = []
    if not _filter_key(spec, out, 0) or len(out) > _MAX_KEY:
        return None
    return tuple(out)


def _filter_key(spec: Any, out: list[Any], depth: int) -> bool:
    if type(spec) is Condition:
        spec = spec.spec
    if type(spec) is not dict or depth > _MAX_FILTER_DEPTH:
        return False
    out.append(dict)
    out.append(len(spec))
    for name, cond in spec.items():
        if type(name) is not str:
            return False
        out.append(name)
        if name in _LOGICAL:
            if type(cond) not in (list, tuple):
                return False
            out.append(len(cond))
            for sub in cond:
                if not _filter_key(sub, out, depth + 1):
                    return False
        elif not _condition_key(cond, out, depth + 1):
            return False
    return True


def _condition_key(cond: Any, out: list[Any], depth: int) -> bool:
    """A field's condition: operators, or a value."""
    kind = type(cond)
    if kind is Trusted:
        out.append(Trusted)
        return _operators_key(cond.operators, out, depth)
    if kind is dict and cond and all(type(op) is str and op.startswith("$") for op in cond):
        out.append(dict)  # operators in a plain dict (strict_values = false)
        return _operators_key(cond, out, depth)
    if kind is Condition:  # $elemMatch takes one
        out.append(Condition)
        return _filter_key(cond.spec, out, depth + 1)
    return _value_key(cond, out, depth)


def _operators_key(ops: Mapping[str, Any], out: list[Any], depth: int) -> bool:
    if depth > _MAX_FILTER_DEPTH:
        return False
    out.append(len(ops))
    for op, arg in ops.items():
        out.append(op)
        if op in _TAKE_OPERATORS:
            if not _condition_key(arg, out, depth + 1):
                return False
        elif not _value_key(arg, out, depth + 1):
            return False
    return True


def _value_key(value: Any, out: list[Any], depth: int) -> bool:
    kind = type(value)
    out.append(kind)
    if kind in _EXACT:
        out.append(value)
        return True
    if depth > _MAX_FILTER_DEPTH:
        return False
    if kind is float:
        out.append(value)
        return bool(value != 0.0 and value == value)  # not a zero (its sign), not NaN
    if kind is _dt.datetime:
        out.append(value)
        # UTC itself or no zone: another zone with the same offset is equal,
        # but is shown otherwise. Equal times may differ in fold.
        zone = value.tzinfo
        return (zone is None or zone is _dt.UTC) and not value.fold
    if kind in _LISTS:
        if len(value) > _MAX_KEY:
            return False
        out.append(len(value))
        return all(_value_key(item, out, depth + 1) for item in value)
    if kind is Literal:
        return _value_key(value.value, out, depth + 1)
    if kind is re.Pattern:
        out.append(value.pattern)
        out.append(value.flags)
        return True
    if isinstance(value, enum.Enum):  # its members are singletons
        out.append(value)
        return True
    # A dict compared as a whole, a Decimal, an object of another type.
    return False


def element_filter(value: Any) -> Mapping[str, Any] | None:
    """The filter that ``value`` puts on array elements that are dicts, such as
    ``{"sku": "x"}`` or ``{"$or": [...]}``. ``None`` if it is not a filter: a
    value, or operators on the element itself (``{"$gt": 5}``)."""
    if isinstance(value, (Condition, Template)):
        return filter_spec(value)
    if isinstance(value, Trusted):
        value = value.operators
    if not isinstance(value, Mapping):
        return None
    for name in value:
        if isinstance(name, str) and name.startswith("$") and name not in _LOGICAL:
            return None
    return value


def compile_filter(
    spec: Mapping[str, Any] | Condition | Template | None, config: Config = _DEFAULTS
) -> Predicate:
    """Validate ``spec`` by the rules of ``config`` and return a predicate over
    records. What the caller does to ``spec`` afterwards changes nothing."""
    return compile_query(spec, config)[0]


#: A filter described for ``senorita._core.Matcher``, which answers on stored
#: records without decoding them (M6 design, step 5; see ``matcher.rs``).
Node = tuple[Any, ...]
#: The comparisons of keys that a filter asks for.
_ORDER: dict[str, Callable[[bytes, bytes], bool]] = {
    "$gt": gt,
    "$gte": ge,
    "$lt": lt,
    "$lte": le,
}
#: What the matcher does not know: for those records the predicate decides.
_UNKNOWN: Node = ("unknown",)
_KNOWN = frozenset({"eq", "in", "cmp", "exists", "type", "contains", "truthy", "length", "regex"})


def compile_query(
    spec: Mapping[str, Any] | Condition | Template | None,
    config: Config = _DEFAULTS,
    fields: set[str] | None = None,
) -> tuple[Predicate, Node]:
    """:func:`compile_filter`, and the same filter described for the matcher
    of stored records: each node from the same values and keys as the
    predicate it stands for, so the two cannot disagree. ``fields``, if
    given, gets the top-level fields that the predicate reads."""
    if spec is None:
        return always, ("and", [])
    return _Compiler(config, fields=fields).filter(spec, 0)


def equalities(
    paths: Sequence[tuple[str, ...]], values: Sequence[Any], config: Config
) -> tuple[Predicate, Node, list[bytes]]:
    """``compile_query()`` of a filter that gives the field at each path the value next
    to it, which is no list and no operator. Also the values' keys."""
    compiler = _Compiler(config)
    compiled = list(map(compiler.eq, paths, values, strict=True))
    return *_both(compiled), [node[2] for _, node in compiled]


def _plain(value: Any) -> int | float | str | None:
    """A target that the matcher may compare with stored values as it is,
    without their keys: a number or a str, which it orders as their keys do."""
    return value if type(value) in (int, float, str) else None


def knows_something(node: Node) -> bool:
    """Whether a matcher of ``node`` can answer for some record."""
    kind = node[0]
    if kind in _KNOWN:
        return True
    if kind == "not":
        return knows_something(node[1])
    return kind in ("and", "or") and any(knows_something(sub) for sub in node[1])


def always(doc: Mapping[str, Any]) -> bool:
    """The predicate of an empty filter."""
    return True


def _all_of(preds: list[Predicate]) -> Predicate:
    if not preds:
        return always
    if len(preds) == 1:
        return preds[0]
    if len(preds) == 2:
        first, second = preds
        return lambda doc: first(doc) and second(doc)
    return lambda doc: all(p(doc) for p in preds)


def _both(compiled: list[tuple[Predicate, Node]]) -> tuple[Predicate, Node]:
    """All of ``compiled``: the predicate and the node of their conjunction."""
    if len(compiled) == 1:
        return compiled[0]
    nodes = [node for _, node in compiled]
    return _all_of([pred for pred, _ in compiled]), (
        nodes[0] if len(nodes) == 1 else ("and", nodes)
    )


class _Compiler:
    """Compiles a filter into a predicate, and a node for the matcher."""

    def __init__(
        self,
        config: Config,
        element_of: tuple[str, ...] | None = None,
        fields: set[str] | None = None,
    ) -> None:
        self.config = config
        self.naive = config.naive_datetime
        self.strict = config.strict_values
        # Set while testing the elements of this field one by one ($elemMatch).
        # The nodes made then are not used: the matcher leaves $elemMatch to
        # the predicate.
        self.element_of = element_of
        # The values a comparison looks at: a field that holds an array also
        # offers its elements (``{"a": 1}`` matches ``[1, 2]``). An element is
        # one value: if it is itself an array, its elements are not searched.
        self.expand: Callable[[list[Any]], Iterator[Any]] = (
            candidates if element_of is None else iter
        )
        # If asked for: the top-level fields that the predicate reads, all
        # that a record decoded for it needs (M6 design, step 8). Fields are
        # read only through ``field``; an element's are inside its own.
        self.fields = fields

    def key(self, value: Any) -> bytes:
        return encode_key(unwrap(value), self.naive)

    def shown(self, parts: tuple[str, ...]) -> tuple[str, ...]:
        """The path that errors show for the field at ``parts``."""
        return parts if self.element_of is None else self.element_of

    def check_depth(self, depth: int) -> None:
        if depth > _MAX_FILTER_DEPTH:
            raise ResourceLimitExceeded("filter is nested too deeply")

    def filter(self, spec: Any, depth: int) -> tuple[Predicate, Node]:
        if depth > _MAX_FILTER_DEPTH:
            self.check_depth(depth)
        compiled: list[tuple[Predicate, Node]] = []
        for name, cond in (spec if type(spec) is dict else filter_spec(spec)).items():
            if not isinstance(name, str):
                raise ValidationError(f"filter keys must be str, got {types_of(name)}")
            if name.startswith("$"):
                compiled.append(self.logical(name, cond, depth))
            else:
                compiled.append(self.field(split_path(name), cond, depth))
        return _both(compiled)

    def logical(self, op: str, cond: Any, depth: int) -> tuple[Predicate, Node]:
        if op not in _LOGICAL:
            raise self.unknown(op)
        if not isinstance(cond, (list, tuple)) or not cond:
            raise ValidationError(f"{op} needs a non-empty list of filters")
        compiled = [self.filter(c, depth + 1) for c in cond]
        subs = [pred for pred, _ in compiled]
        nodes = [node for _, node in compiled]
        if op == "$and":
            return _all_of(subs), ("and", nodes)
        if op == "$or":
            return (lambda doc: any(p(doc) for p in subs)), ("or", nodes)
        return (lambda doc: not any(p(doc) for p in subs)), ("not", ("or", nodes))

    def unknown(self, op: str) -> ValidationError:
        if op in _NEVER:
            return ValidationError(f"{op} is not supported: Senorita never runs code in queries")
        if op in _LATER:
            return ValidationError(f"operator {op} is not supported yet")
        return ValidationError(f"unknown operator {shown(op)}")

    def field(self, parts: tuple[str, ...], cond: Any, depth: int) -> tuple[Predicate, Node]:
        if self.fields is not None:
            self.fields.add(parts[0])
        # What most conditions are, first.
        kind = type(cond)
        if kind is Trusted:
            return self.operators(parts, cond.operators, depth)
        if kind is Literal or kind in _EXACT:
            return self.eq(parts, cond)
        if isinstance(cond, re.Pattern):
            return self.regex(parts, self.compile_regex(cond))
        if isinstance(cond, (Condition, Template)):
            what = "a t-string" if isinstance(cond, Template) else "a condition built with F"
            raise ValidationError(
                f"field {shown('.'.join(parts))} got {what}, which is a whole filter: pass it as "
                "the filter, or combine conditions with &, | and ~"
            )
        ops = operators_in(cond, self.strict, "field", parts)
        return self.eq(parts, cond) if ops is None else self.operators(parts, ops, depth)

    def operators(
        self, parts: tuple[str, ...], ops: Mapping[str, Any], depth: int
    ) -> tuple[Predicate, Node]:
        """Every operator of one dict, applied to the field at ``parts``."""
        self.check_depth(depth)
        if len(ops) == 1:
            [(only, arg)] = ops.items()
            if only in _ORDER:
                return self.compare(parts, only, arg)
        compiled: list[tuple[Predicate, Node]] = []
        if "$regex" in ops:
            pattern, options = unwrap(ops["$regex"]), unwrap(ops.get("$options"))
            compiled.append(self.regex(parts, self.compile_regex(pattern, options)))
        elif "$options" in ops:
            raise ValidationError("$options needs a $regex next to it")
        compiled += [
            self.operator(parts, op, arg, depth)
            for op, arg in ops.items()
            if op not in ("$regex", "$options")
        ]
        return _both(compiled)

    def compile_regex(self, pattern: Any, options: Any = None) -> Any:
        return compile_regex(pattern, options, self.config.max_regex_length)

    def regex(self, parts: tuple[str, ...], pattern: Any) -> tuple[Predicate, Node]:
        """Strings (and string elements of arrays) the pattern matches anywhere."""
        is_match = pattern.is_match
        expand = self.expand
        return (
            lambda doc: any(isinstance(c, str) and is_match(c) for c in expand(resolve(doc, parts)))
        ), ("regex", parts, pattern)

    def operator(
        self, parts: tuple[str, ...], op: str, arg: Any, depth: int
    ) -> tuple[Predicate, Node]:
        # These take a condition (_TAKE_OPERATORS), so their operand is not
        # unwrapped: a literal() there must not turn back into operators.
        if op == "$not":
            return self.not_(parts, arg, depth)
        if op == "$elemMatch":
            return self.elem_match(parts, arg, depth), _UNKNOWN
        if op == "$length":
            return self.length(parts, arg, depth)
        arg = unwrap(arg)
        if op == "$eq":
            return self.eq(parts, arg)
        if op == "$ne":
            eq, node = self.eq(parts, arg)
            return (lambda doc: not eq(doc)), ("not", node)
        if op in ("$in", "$nin"):
            pred, node = self.in_(parts, op, arg)
            if op == "$in":
                return pred, node
            return (lambda doc: not pred(doc)), ("not", node)
        if op in _ORDER:
            return self.compare(parts, op, arg)
        if op == "$exists":
            if not isinstance(arg, (bool, int)):
                raise ValidationError("$exists needs true or false")
            want = bool(arg)
            return (lambda doc: bool(resolve(doc, parts)) == want), ("exists", parts, want)
        if op == "$contains":
            return self.contains(parts, arg)
        if op == "$truthy":
            if not isinstance(arg, bool):
                raise ValidationError("$truthy needs true or false")
            return (lambda doc: any(map(bool, resolve(doc, parts))) is arg), ("truthy", parts, arg)
        if op == "$type":
            return self.type_(parts, arg)
        if op == "$all":
            return self.all_(parts, arg)
        if op == "$size":
            if isinstance(arg, bool) or not isinstance(arg, int) or arg < 0:
                raise ValidationError("$size needs a non-negative int")
            is_list = ("type", parts, _TYPE_TAGS["list"])
            as_long = ("length", parts, ("eq", ("n",), encode_key(arg), False, _plain(arg)))
            return (
                lambda doc: any(isinstance(v, list) and len(v) == arg for v in resolve(doc, parts))
            ), ("and", [is_list, as_long])
        raise self.unknown(op)

    def contains(self, parts: tuple[str, ...], target: Any) -> tuple[Predicate, Node]:
        """``target in field``, as in Python, and false where Python raises."""
        tkey = self.key(target)
        is_text, is_bytes = isinstance(target, str), isinstance(target, (bytes, bytearray))
        part = target if is_text else bytes(target) if is_bytes else None

        def holds(value: Any) -> bool:
            if isinstance(value, list):
                return any(encode_key(element, "utc") == tkey for element in value)
            if isinstance(value, (str, Mapping)):
                return is_text and target in value
            return is_bytes and isinstance(value, bytes) and target in value

        node = ("contains", parts, tkey, _plain(target), part)
        return (lambda doc: any(map(holds, resolve(doc, parts)))), node

    def length(self, parts: tuple[str, ...], arg: Any, depth: int) -> tuple[Predicate, Node]:
        """``len(field)`` compared as a field that holds it would be, one that is
        missing where the field has no length."""
        ops = operators_in(arg, self.strict, "$length on", self.shown(parts))
        for op, value in ({"$eq": arg} if ops is None else ops).items():
            value = unwrap(value)
            numbers = value if op in ("$in", "$nin") else [value]
            if (
                op not in _COMPARE
                or not isinstance(numbers, (list, tuple, set, frozenset))
                or not all(map(_TYPE_CHECKS["number"], map(unwrap, numbers)))
            ):
                raise ValidationError(
                    "$length takes a number, or comparisons with numbers such as {'$gt': 2}"
                )
        test, node = _Compiler(self.config).operators(("n",), ops or {"$eq": arg}, depth + 1)
        return (lambda doc: test({"n": [len(v) for v in resolve(doc, parts) if _has_length(v)]})), (
            "length",
            parts,
            node,
        )

    def not_(self, parts: tuple[str, ...], arg: Any, depth: int) -> tuple[Predicate, Node]:
        ops = operators_in(arg, self.strict, "$not on", self.shown(parts))
        if ops is None:
            raise ValidationError("$not needs an operator dict, e.g. {'$not': {'$gt': 5}}")
        inner, node = self.operators(parts, ops, depth + 1)
        return (lambda doc: not inner(doc)), ("not", node)

    def eq(self, parts: tuple[str, ...], target: Any) -> tuple[Predicate, Node]:
        target = unwrap(target)
        tkey = encode_key(target, self.naive)
        match_missing = target is None
        expand = self.expand

        def pred(doc: Mapping[str, Any]) -> bool:
            values = resolve(doc, parts)
            if not values:
                return match_missing
            return any(encode_key(c, "utc") == tkey for c in expand(values))

        return pred, ("eq", parts, tkey, match_missing, _plain(target))

    def check_count(self, op: str, values: Any) -> None:
        limit = self.config.max_in_values
        if len(values) > limit:
            raise ResourceLimitExceeded(f"{op} lists more than max_in_values ({limit}) values")

    def all_(self, parts: tuple[str, ...], arg: Any) -> tuple[Predicate, Node]:
        """Equal to every one of the values: each is the field, or one of its elements."""
        if not isinstance(arg, (list, tuple)):
            raise ValidationError("$all needs a list")
        self.check_count("$all", arg)
        if not arg:
            return (lambda doc: False), ("or", [])
        wanted = {self.key(v) for v in arg}
        match_missing = all(unwrap(v) is None for v in arg)
        expand = self.expand

        def pred(doc: Mapping[str, Any]) -> bool:
            values = resolve(doc, parts)
            if not values:
                return match_missing
            return wanted.issubset(encode_key(c, "utc") for c in expand(values))

        return pred, ("and", [self.eq(parts, v)[1] for v in arg])

    def in_(self, parts: tuple[str, ...], op: str, arg: Any) -> tuple[Predicate, Node]:
        if not isinstance(arg, (list, tuple, set, frozenset)):
            raise ValidationError(f"{op} needs a list")
        self.check_count(op, arg)
        tkeys = {self.key(v) for v in arg}
        match_missing = any(unwrap(v) is None for v in arg)
        expand = self.expand

        def pred(doc: Mapping[str, Any]) -> bool:
            values = resolve(doc, parts)
            if not values:
                return match_missing
            return any(encode_key(c, "utc") in tkeys for c in expand(values))

        return pred, ("in", parts, list(tkeys), match_missing)

    def compare(self, parts: tuple[str, ...], op: str, arg: Any) -> tuple[Predicate, Node]:
        value = unwrap(arg)
        tkey = encode_key(value, self.naive)
        tclass = type_class(tkey)
        test = _ORDER[op]
        expand = self.expand

        def pred(doc: Mapping[str, Any]) -> bool:
            for c in expand(resolve(doc, parts)):
                k = encode_key(c, "utc")
                if type_class(k) == tclass and test(k, tkey):
                    return True
            return False

        return pred, ("cmp", op, parts, tkey, _plain(value))

    def type_(self, parts: tuple[str, ...], arg: Any) -> tuple[Predicate, Node]:
        names = list(arg) if isinstance(arg, (list, tuple)) else [arg]
        checks, tags = [], b""
        for name in names:
            check = _TYPE_CHECKS.get(name) if isinstance(name, str) else None
            if check is None:
                raise ValidationError(
                    f"unknown $type; use one of {', '.join(sorted(_TYPE_CHECKS))}"
                )
            checks.append(check)
            tags += _TYPE_TAGS[name]
        expand = self.expand
        return (
            lambda doc: any(check(v) for v in expand(resolve(doc, parts)) for check in checks)
        ), ("type", parts, tags)

    def elem_match(self, parts: tuple[str, ...], arg: Any, depth: int) -> Predicate:
        spec = element_filter(arg)
        if spec:
            # A filter on the fields of each element, with the rules of any filter.
            sub = _Compiler(self.config).filter(spec, depth + 1)[0]

            def element_ok(element: Any) -> bool:
                return isinstance(element, Mapping) and sub(element)
        else:
            ops = operators_in(arg, self.strict, "$elemMatch on", self.shown(parts))
            if ops is None:
                raise ValidationError("$elemMatch needs a non-empty filter or dict of operators")
            # Each element is one value: an element that is itself an array
            # is not searched (MongoDB: [[1, 2]] has no element equal to 2).
            tester = _Compiler(self.config, element_of=self.shown(parts))
            inner = tester.operators(("e",), ops, depth + 1)[0]

            def element_ok(element: Any) -> bool:
                return inner({"e": element})

        return lambda doc: any(
            isinstance(v, list) and any(element_ok(e) for e in v) for v in resolve(doc, parts)
        )


def _has_length(value: Any) -> bool:
    return isinstance(value, (str, list, Mapping, bytes))


_PY_FLAGS = {re.IGNORECASE: "i", re.MULTILINE: "m", re.DOTALL: "s", re.VERBOSE: "x"}


def compile_regex(pattern: Any, options: Any, max_length: int) -> Any:
    """A linear-time ``senorita._core.Regex`` from a string or an ``re.Pattern``."""
    from .._core import Regex

    if isinstance(pattern, re.Pattern):
        if options is not None:
            raise ValidationError("$options cannot be combined with a compiled re.Pattern")
        flags = pattern.flags & ~re.UNICODE  # str patterns always carry UNICODE
        letters = "".join(letter for flag, letter in _PY_FLAGS.items() if flags & flag)
        if flags & ~sum(_PY_FLAGS):
            raise ValidationError(
                "unsupported re flags in the pattern; use IGNORECASE, MULTILINE, DOTALL, VERBOSE"
            )
        pattern, options = pattern.pattern, letters
        if not isinstance(pattern, str):
            raise ValidationError("bytes patterns are not supported; use a str pattern")
    if not isinstance(pattern, str):
        raise ValidationError(f"$regex needs a string pattern, got {types_of(pattern)}")
    if options is None:
        options = ""
    if not isinstance(options, str):
        raise ValidationError(f"$options must be a string such as 'i', got {types_of(options)}")
    try:
        return Regex(pattern, options, max_length)
    except UnicodeEncodeError:  # its message and attributes hold the text
        raise ValidationError(
            "a pattern holds half of a surrogate pair, which is not valid Unicode"
        ) from None
