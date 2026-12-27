"""Query planning and execution (plan section 8.10).

The planner only decides *where to look*. Every record it fetches is checked
against the whole filter again, so a plan may look in more places than
needed, but it must never skip a record that matches.

Plans, best first:

``IDHACK``   point lookups of ``_id`` values in the primary tree
``IXSCAN``   ranges of one secondary index, then fetch each record
``COLLSCAN`` the whole primary tree, in ``_id`` order

Index choice ranks: a unique index matched on every field, the longest
equality prefix, a range on the next field, delivering the requested sort. Where
there is a choice, the planner also looks into the indexes (``Trial``): the one
with the fewest entries to go through wins, or one that has enough sooner.

Sorted results are identical whatever the plan: when an index delivers the
order, records with equal sort keys are regrouped into ``_id`` order, which is
what a full scan with a stable sort produces. Without ``sort()`` the order is
unspecified (``_id`` order for full scans, index order otherwise).

The engine looks at the records of a scan where they lie, with a matcher made
of the filter (M6 design, step 5), and hands over only those that match, or
those that the matcher cannot decide about.

Every query runs on a :class:`~senorita._query.limits.Budget`: its time is
checked every few records, and a sort may hold only so much. Reads come in
chunks that stay small however big the records are.
"""

from __future__ import annotations

import heapq
import itertools
import math
import re
import string
import sys
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence, Set
from dataclasses import dataclass, field, replace
from functools import lru_cache
from itertools import batched, islice, repeat
from operator import itemgetter
from time import monotonic
from typing import Any, Literal, NamedTuple

from .._codec import NaivePolicy, decode_record
from .._core import Decoder, Grouper, Matcher, NotAtOnce, Sorter, as_record
from .._keys import K_LIST, K_NAN, K_NULL, K_POS_INF, encode_key, invert
from .._query import Predicate, always, compile_sort, filter_spec
from .._query.limits import Budget
from .._query.operators import Literal as LiteralValue
from .._query.operators import Trusted, operators_in, unwrap
from .._query.paths import split_path
from .._query.shape import Projection, SortKey
from ..errors import ResourceLimitExceeded, ValidationError, shown
from ..storage import CHUNK_BYTES, Snapshot, TreeId
from ._indexes import ID_INDEX, NOTHING, Fields, IndexSpec

__all__ = [
    "HINT_NATURAL",
    "Bounds",
    "Explain",
    "FilterBounds",
    "Plan",
    "Trial",
    "count_matches",
    "execute",
    "extract_bounds",
    "give_matches",
    "in_order",
    "list_decoder",
    "plan_query",
    "points_range",
    "sorted_lists",
    "sorts_stored",
    "whole_lists",
]

HINT_NATURAL = "$natural"
_MAX_POINT_COMBOS = 4096
#: Records between two looks at the clock. Few, because one can take long: a
#: chunk of them is at most about 4 MiB, but a filter can have any length.
_CHECK_EVERY = 16
_TOP = b"\xff"  # greater than any key byte that can follow a complete component

Match = tuple[bytes, bytes, dict[str, Any]]  # (primary key, raw record, decoded record)
_PK = itemgetter(0)  # a match's primary key
SortFields = list[tuple[tuple[str, ...], int]]


# --- statistics -----------------------------------------------------------------------


@dataclass
class Explain:
    """What a query did: returned by ``Cursor.explain()``."""

    #: ``"IDHACK"`` (records by their ``_id``), ``"IXSCAN"`` (a part of an
    #: index), ``"COLLSCAN"`` (every record, or a range of ``_id``) or ``"EOF"``
    #: (nothing to read).
    plan: str
    #: The index that was used.
    winning_index: str | None
    #: What part of it, by field.
    bounds: dict[str, Any]
    #: Whether it was read backwards.
    reverse: bool
    #: Whether the records had to be sorted. An index in the right order saves
    #: that.
    sort_in_memory: bool
    #: How many entries of the index, or how many ``_id``, were looked at.
    keys_examined: int = 0
    #: How many records were read. Many more than ``returned`` ask for an index.
    records_examined: int = 0
    #: How many records matched.
    returned: int = 0
    #: The indexes that could serve it, the best one by the rules first, with their
    #: ``score``. If it took more than the rules to choose, ``entries`` says how many
    #: each of them has to go through, as far as they were counted.
    candidates: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """The same as a dict, for a log or as JSON."""
        return {
            "plan": self.plan,
            "winning_index": self.winning_index,
            "bounds": self.bounds,
            "reverse": self.reverse,
            "sort_in_memory": self.sort_in_memory,
            "keys_examined": self.keys_examined,
            "records_examined": self.records_examined,
            "returned": self.returned,
            "candidates": self.candidates,
        }


# --- bounds from a filter ---------------------------------------------------------------


_NUMBER_TAGS = (K_NAN, K_POS_INF)  # first and last of the number tags


def _class_range(key: bytes) -> tuple[int, int]:
    """First-byte range of the type class ``key`` belongs to.

    All number tags (NaN, -inf, negative, zero, positive, +inf) form one class.
    """
    if _NUMBER_TAGS[0] <= key[0] <= _NUMBER_TAGS[1]:
        return _NUMBER_TAGS
    return key[0], key[0]


#: Fields that never held a text, each with the tree of an index that has it
#: (``_texts.only_lists``).
Lists = Set[tuple[TreeId, str]]


@dataclass(slots=True)
class Bounds:
    """Index-usable conditions on one field.

    All of them hold for a record that matches. In a field that holds an array,
    each may be met by another element, so a multikey index looks for one of
    them only, and the filter checks the others.
    """

    points: dict[bytes, Any] | None = None  # encoded equality values -> display values
    fewest: dict[bytes, Any] | None = None  # the shortest of the lists that made ``points``
    #: The key of an element that the field must have, if it holds an array.
    #: For an index on a field that never held a text (``_texts.py``).
    element: bytes | None = None
    lower: tuple[bytes, bool] | None = None  # (encoded bound, inclusive)
    upper: tuple[bytes, bool] | None = None
    klass: tuple[int, int] | None = None
    contradiction: bool = False
    display: dict[str, Any] = field(default_factory=dict)

    @property
    def has_range(self) -> bool:
        return self.lower is not None or self.upper is not None

    def add_points(self, values: dict[bytes, Any]) -> None:
        if self.points is None or self.fewest is None:
            self.points = self.fewest = values
            return
        self.points = {k: v for k, v in self.points.items() if k in values}
        if len(values) < len(self.fewest):
            self.fewest = values

    def keys(self, spec: IndexSpec, path: str, lists: Lists) -> list[bytes] | None:
        """The keys to look for in ``spec``, sorted; ``None`` if there are none
        that all matches have."""
        if self.points is not None:
            if spec.multikey:
                return sorted(self.fewest or ())
            return sorted(k for k in self.points if not self.has_range or self.in_range(k))
        if self.element is not None and (spec.tree, path) in lists:
            return [self.element]
        return None

    def add_range(self, op: str, key: bytes) -> None:
        klass = _class_range(key)
        if self.klass is not None and self.klass != klass:
            self.contradiction = True
        self.klass = klass
        inclusive = op in ("$gte", "$lte")
        if op in ("$gt", "$gte"):
            if (
                self.lower is None
                or key > self.lower[0]
                or (key == self.lower[0] and not inclusive)
            ):
                self.lower = (key, inclusive)
        elif self.upper is None or key < self.upper[0] or (key == self.upper[0] and not inclusive):
            self.upper = (key, inclusive)

    def in_range(self, key: bytes) -> bool:
        if self.contradiction:
            return False
        if self.klass is not None and not self.klass[0] <= key[0] <= self.klass[1]:
            return False
        if self.lower is not None:
            lo, inc = self.lower
            if key < lo or (key == lo and not inc):
                return False
        if self.upper is not None:
            hi, inc = self.upper
            if key > hi or (key == hi and not inc):
                return False
        return True


def _is_listy(value: Any) -> bool:
    return isinstance(value, (list, tuple))


class FilterBounds(dict[str, Bounds]):
    """What a filter says of each field, as far as an index can use it."""

    __slots__ = ("complete",)

    def __init__(self) -> None:
        #: The filter says nothing else: in a field without arrays, exactly the values
        #: within the bounds match.
        self.complete = True


def extract_bounds(spec: Mapping[str, Any] | None, naive: NaivePolicy) -> FilterBounds:
    """Per-field equality points and ranges from the top level and ``$and``.

    ``spec`` has been through ``compile_filter()``, which refuses operators
    that the cluster's ``strict_values`` does not allow."""
    out = FilterBounds()
    if spec:
        _visit(spec, out, naive)
    return out


# Plain functions, not closures: a recursive closure refers to itself, and
# every query would leave a reference cycle for the garbage collector.


def _bounds_of(out: FilterBounds, path: str) -> Bounds:
    found = out.get(path)
    if found is None:
        found = out[path] = Bounds()
    return found


def _equal(out: FilterBounds, path: str, value: Any, naive: NaivePolicy) -> None:
    if isinstance(value, re.Pattern):
        _beginning(out, path, value, None)
    if _is_listy(value) or isinstance(value, re.Pattern):
        out.complete = False
        return  # whole-array equality and regexes cannot use index points
    on = _bounds_of(out, path)
    on.add_points({encode_key(value, naive): value})
    on.display.setdefault("eq", []).append(value)


#: What may follow a backslash in a regular expression and then stands for
#: itself. With letters and digits, it is a class, a position or a character,
#: and with < and > the edge of a word.
_PUNCTUATION = frozenset(string.punctuation + " \t\n\r\v\f") - {"<", ">"}
_SPECIAL = frozenset(".[](){}?*+|^$\\")


def fixed_beginning(pattern: str, options: str) -> str:
    """The text that everything which ``pattern`` finds begins with: ``"ab"``
    for ``^ab.*c``. Empty if there is none, or if it is not plain to see."""
    if not pattern.startswith("^") or not set(options) <= {"s"}:
        return ""
    if "|" in re.sub(r"(?s)\\.", "", pattern):
        return ""  # it may find something else as well
    text = ""
    at = 1
    while at < len(pattern):
        char = pattern[at]
        if char == "\\" and pattern[at + 1 : at + 2] in _PUNCTUATION:
            at += 1
            char = pattern[at]
        elif char in _SPECIAL:
            break
        at += 1
        if pattern[at : at + 1] in ("*", "?", "{"):
            break  # it may be missing
        text += char
    return text


def _after(text: str) -> str | None:
    """The first text after all that begin with ``text``."""
    text = text.rstrip(chr(sys.maxunicode))
    if not text:
        return None
    last = ord(text[-1]) + 1
    return text[:-1] + chr(0xE000 if last == 0xD800 else last)  # no halves of surrogate pairs


def _beginning(out: FilterBounds, path: str, pattern: Any, options: Any) -> None:
    """A regular expression with a fixed beginning finds a range of texts."""
    if isinstance(pattern, re.Pattern):
        pattern, options = pattern.pattern, "?" if pattern.flags & ~(re.UNICODE | re.DOTALL) else ""
    text = fixed_beginning(pattern, options or "")
    if text:
        on = _bounds_of(out, path)
        on.add_range("$gte", encode_key(text))
        if (after := _after(text)) is not None:
            on.add_range("$lt", encode_key(after))
        on.display["startswith"] = text


def _visit(node: Mapping[str, Any], out: FilterBounds, naive: NaivePolicy) -> None:
    for name, cond in node.items():
        if name == "$and":
            for sub in cond:
                _visit(sub if type(sub) is dict else filter_spec(sub), out, naive)
            continue
        if name.startswith("$"):
            out.complete = False
            continue  # $or / $nor: not used for bounds in M2
        kind = type(cond)
        ops = (
            cond.operators
            if kind is Trusted
            else None
            if kind is LiteralValue
            else operators_in(cond)
        )
        if ops is None:
            _equal(out, name, unwrap(cond), naive)
            continue
        for op, arg in ops.items():
            value = unwrap(arg)
            if op in _RANGES:
                key = encode_key(value, naive)
                if key[0] != K_LIST:
                    on = _bounds_of(out, name)
                    on.add_range(op, key)
                    on.display[op[1:]] = value
                    if key[0] != K_NULL:  # an index has the same key for a missing field
                        continue
            elif op == "$eq":
                _equal(out, name, value, naive)
                continue
            elif op == "$contains":
                on = _bounds_of(out, name)
                key = encode_key(value, naive)
                if isinstance(value, (str, bytes, bytearray)):
                    on.element = key
                else:  # only an array contains it
                    on.add_points({key: value})
                on.display["contains"] = value
            elif op == "$regex":
                _beginning(out, name, value, unwrap(ops.get("$options")))
            elif op == "$in":
                values = [unwrap(v) for v in value]
                if not any(_is_listy(v) for v in values):
                    on = _bounds_of(out, name)
                    on.add_points({encode_key(v, naive): v for v in values})
                    on.display.setdefault("in", []).extend(values)
                    continue
            out.complete = False


_RANGES = frozenset({"$gt", "$gte", "$lt", "$lte"})


def id_keys(found: dict[str, Bounds], key: str) -> list[bytes] | None:
    """Sorted primary keys when the filter pins ``key``, the field that
    identifies a record, to points, else ``None``."""
    on_key = found.get(key)
    if on_key is None or on_key.points is None:
        return None
    return sorted(k for k in on_key.points if not on_key.has_range or on_key.in_range(k))


# --- plans ------------------------------------------------------------------------------


Range = tuple[bytes | None, bytes | None, bool]
"""What to read of a tree: the first key, the key to stop before (``None``: no
limit there), and whether to read it backwards."""


@dataclass
class Plan:
    kind: str  # "IDHACK" | "IXSCAN" | "COLLSCAN"
    index: IndexSpec | None = None
    ranges: list[Range] = field(default_factory=lambda: [(None, None, False)])  # in this order
    keys: list[bytes] | None = None  # IDHACK
    provides_sort: bool = False
    reverse: bool = False
    #: Records with equal sort keys already arrive in primary-key order, so no
    #: regrouping is needed (and a limited read may stop at exactly the limit).
    ties_in_pk_order: bool = False
    #: Several entries of the index can lead to one record.
    repeats: bool = False
    bounds: dict[str, Any] = field(default_factory=dict)
    candidates: list[dict[str, Any]] = field(default_factory=list)
    #: If it provides the sort: what the entries of all records with the same sort
    #: key begin with. For each field of the index, the value that all matches have
    #: there, or which part of the sort key it is; and so for the key of the record,
    #: with which an entry ends, if the sort has it, too.
    place: tuple[bytes | int, ...] = ()
    #: Its entries are the matches, each of them once: to count them, nobody has to
    #: look at the records.
    exact: bool = False
    #: If its records have to be sorted: a plan that gives them in order, for when
    #: they do not fit into memory. And whether that has happened.
    ordered: Plan | None = None
    too_large: bool = False
    #: How many entries the queries with this plan went through, and how many queries
    #: that were. After ``enough`` entries, the plan is made again: it was not such a
    #: good one, or it is none any more, because the data has changed.
    seen: int = 0
    runs: int = 0
    enough: float = math.inf

    @property
    def covers(self) -> bool:
        """Whether nothing but the primary key tells entries with the same sort key
        apart."""
        return self.index is not None and len(self.place) >= len(self.index.fields)

    def ran(self, stats: Explain) -> None:
        self.runs += 1
        self.seen += max(stats.keys_examined, stats.records_examined)


def _component(key: bytes, direction: int) -> bytes:
    return key if direction > 0 else invert(key)


def _range_bytes(prefix: bytes, b: Bounds, direction: int, multikey: bool) -> tuple[bytes, bytes]:
    """Byte interval of keys whose next component satisfies ``b``'s range."""
    lower, upper, klass = b.lower, b.upper, b.klass
    if multikey:
        # Different array elements may satisfy each side: keep one side only,
        # with its own type (the other one's may differ).
        if lower is not None:
            upper = None
        side = lower or upper
        klass = None if side is None else _class_range(side[0])
    assert klass is not None
    cls_lo, cls_hi = klass
    if direction > 0:
        start = prefix + (lower[0] if lower else bytes([cls_lo]))
        if lower is not None and not lower[1]:
            start += _TOP
        if upper is None:
            end = prefix + bytes([cls_hi + 1])
        else:
            end = prefix + upper[0] + (_TOP if upper[1] else b"")
    else:  # descending: values reversed, so the upper value bound comes first
        start = prefix + (invert(upper[0]) if upper else bytes([255 - cls_hi]))
        if upper is not None and not upper[1]:
            start += _TOP
        if lower is None:
            end = prefix + bytes([256 - cls_lo])
        else:
            end = prefix + invert(lower[0]) + (_TOP if lower[1] else b"")
    return start, end


def points_range(components: Iterable[tuple[bytes, int]]) -> Range:
    """The entries of an index that begin with the values which have these keys, each
    with the direction of its field."""
    prefix = b"".join([_component(key, direction) for key, direction in components])
    return prefix, prefix + _TOP, False


def _sort_order(
    spec: IndexSpec,
    fields: Fields,
    constant: Mapping[str, bytes],
    sort_fields: SortFields | None,
    key: str,
) -> bool | None:
    """``False``/``True`` (forward/reverse) if scanning ``spec``, whose entries have
    these ``fields``, yields the requested order; ``None`` if it does not."""
    if not sort_fields:
        return None
    if spec.multikey and [p for p, _ in sort_fields] != [(key,)]:
        # An array is sorted by one of its elements, and has an entry for each of them.
        # But the records with one element come in the order of their keys.
        return None
    paths = [p for p, _ in fields]
    i = 0
    flip: int | None = None
    for parts, direction in sort_fields:
        path = ".".join(parts)
        if path in constant:
            continue  # sorting on a field pinned to one value changes nothing
        while i < len(paths) and paths[i] in constant:
            i += 1
        if i >= len(paths) or paths[i] != path:
            return None
        relative = direction * fields[i][1]
        if flip is None:
            flip = relative
        elif flip != relative:
            return None
        i += 1
    return flip == -1


def _place(
    fields: Fields, constant: dict[str, bytes], sort_fields: SortFields
) -> tuple[bytes | int, ...]:
    """``Plan.place``."""
    positions = {".".join(parts): i for i, (parts, _) in enumerate(sort_fields)}
    place: list[bytes | int] = []
    for path, _ in fields:
        if path in constant:
            place.append(constant[path])
        elif path in positions:
            place.append(positions[path])
        else:
            break
    return tuple(place)


def _backwards(lo: bytes | None, hi: bytes | None, prefix: bytes, last: int) -> list[Range]:
    """The keys from ``lo`` to ``hi``, which begin with ``prefix``, for a read
    that goes backwards: in the order of the keys, so the caller turns the list
    round. But those with equal values are read forwards, so that their records
    come in primary-key order. They are all of them, if the prefix has a value for
    each field (``last`` is 0). Or else, they are those without a value for the
    last field, at one end; ``last`` is its direction."""
    if not last:
        return [(lo, hi, False)]
    first, stop = lo or b"", hi or _TOP
    border = prefix + bytes([K_NULL + 1 if last > 0 else 255 - K_NULL])
    parts = (first, min(stop, border), last < 0), (max(first, border), stop, last > 0)
    return [part for part in parts if part[0] < part[1]]


def _index_plan(
    spec: IndexSpec,
    found: Mapping[str, Bounds],
    sort_fields: SortFields | None,
    lists: Lists,
    key: str,
) -> tuple[tuple[Any, ...], Plan] | None:
    named = len(spec.fields)
    # Unless the index is unique, its entries end with the key of their record, which
    # is as good as one more field.
    alone = spec.unique or any(path == key for path, _ in spec.fields)
    fields = spec.fields if alone else (*spec.fields, (key, 1))
    eq: list[tuple[str, int, list[bytes]]] = []
    range_field: tuple[str, int, Bounds] | None = None
    combos = 1
    for path, direction in fields:
        b = found.get(path)
        points = None if b is None else b.keys(spec, path, lists)
        if points is not None:
            # One long list is as long as the filter, but several multiply.
            if min(combos, len(points)) > 1 and combos * len(points) > _MAX_POINT_COMBOS:
                break
            combos *= max(len(points), 1)
            eq.append((path, direction, [_component(k, direction) for k in points]))
            continue
        if b is not None and b.has_range:
            if b.contradiction and (path == key or not spec.multikey):
                eq.append((path, direction, []))  # nothing can match
            else:
                range_field = (path, direction, b)
        break

    constant = {path: pts[0] for path, _, pts in eq if len(pts) == 1}
    order = _sort_order(spec, fields, constant, sort_fields, key)
    if not eq and range_field is None and order is None:
        return None

    points_of = [sorted(pts) if len(pts) > 1 else pts for _, _, pts in eq]
    # In a unique index, records without one of the values are the only ones
    # that share an entry's values (``_indexes.py``).
    single = spec.unique and all(NOTHING.isdisjoint(pts) for pts in points_of)
    free = max(named - len(eq), 0)
    place = () if order is None else _place(fields, constant, sort_fields or [])
    # Read forwards, records with equal sort keys come in primary-key order if nothing
    # else tells their entries apart. Read backwards, they come in the wrong order,
    # but not if the sort has the key, too, or if all of them can be read forwards.
    in_pk_order = order is not None and len(place) >= named
    turned = False
    if order and len(place) == named:
        in_pk_order = turned = free == 0 or (free == 1 and single)

    ranges: list[Range] = []
    combos_of = itertools.product(*points_of)
    prefixes = points_of[0] if len(points_of) == 1 else map(b"".join, combos_of)
    for prefix in prefixes:
        lo: bytes | None = None
        hi: bytes | None = None  # without a prefix and a range, the whole index
        if range_field is not None:
            path, direction, b = range_field
            lo, hi = _range_bytes(prefix, b, direction, spec.multikey and path != key)
        elif prefix:
            lo, hi = prefix, prefix + _TOP
        if turned:
            ranges += _backwards(lo, hi, prefix, spec.fields[-1][1] if free else 0)
        else:
            ranges.append((lo, hi, bool(order)))
    if order:
        ranges.reverse()

    full_point = single and free == 0 and combos == 1
    score = (full_point, len(eq), range_field is not None, order is not None, -named)
    bounds = {path: found[path].display for path, _, _ in eq if path in found}
    if range_field is not None:
        bounds[range_field[0]] = range_field[2].display
    everything = isinstance(found, FilterBounds) and found.complete and len(bounds) == len(found)
    return score, Plan(
        kind="IXSCAN",
        index=spec,
        ranges=ranges,
        provides_sort=order is not None,
        reverse=bool(order),
        ties_in_pk_order=in_pk_order,
        # A record with an array has an entry for each element, but only one with
        # the same values for all fields.
        repeats=spec.multikey and (free > 0 or combos > 1),
        bounds=bounds,
        place=place,
        exact=everything and not spec.multikey,
    )


#: An index that leads to at most this many entries needs no better one.
_GOOD = 64
#: How many entries a trial counts in each index at first. As long as none has fewer,
#: it goes on with four times as many: so it takes a small part of what the query takes.
_SOME = 256
#: The way to each range of an index takes as long as this many entries. If there are
#: more ranges than ``_SAMPLE``, only some of them are counted.
_SEEK, _SAMPLE = 8, 32
#: An entry of an index takes as long as this many records of a scan, because its
#: record is somewhere else.
_APART = 3
#: A plan is made again after it went through this many times the entries that were
#: expected, and this many more.
_TIMES, _MORE = 8, 4096


@dataclass(frozen=True, slots=True)
class Trial:
    """Looks into the indexes, where the rules cannot tell which one is best: one
    word in the filter may match nearly all records, and the next one a single one.

    What it finds holds for the moment. So a plan is made again after a while, and
    what the last one has really cost counts more than what it was expected to.

    Costs are in entries of an index that a query goes through. A record of a scan costs
    less (``_APART``), and as much as that again if a sort has to keep it."""

    view: Snapshot
    tree: TreeId
    matcher_of: Callable[[], Matcher | None]
    #: How many matches the reader wants (``None``: all).
    stop: int | None = None
    last: Plan | None = None
    #: Raises an error when the time of the query is over.
    check: Callable[[], None] | None = None

    def choose(self, plans: list[Plan], scan: Plan, order: SortFields | None) -> Plan:
        """One of ``plans``, the best one by the rules first, or ``scan``, which reads
        every record."""
        best, cost = self._cheapest(plans, scan, order)
        best.enough = _TIMES * cost + _MORE
        return best

    def _cheapest(
        self, plans: list[Plan], scan: Plan, order: SortFields | None
    ) -> tuple[Plan, float]:
        best, cost = plans[0], math.inf
        stop, last = self.stop, self.last
        narrow = [plan for plan in plans if plan.bounds]
        #: Those that can have enough before they are through.
        early: list[Plan] = []
        if stop is not None:
            early = [plan for plan in (*plans, scan) if plan.provides_sort] if order else narrow
        if last is not None:
            for plan in (*plans, scan):
                if plan.index is last.index:
                    best, cost = plan, self._was(plan, last, order)
        elif (
            len(narrow) < 2
            and len(best.ranges) <= _SOME
            and (not early or not order or best.provides_sort)
        ):
            return best, 0  # there is no choice

        most = _SOME
        while True:
            for plan in narrow:
                needs = self._entries(plan, order, min(cost, most))
                if needs < min(cost, most):
                    best, cost = plan, needs
                    if needs <= _GOOD:
                        return best, cost
            for plan in early:
                looks = self._looks(plan, int(min(cost, most) / 4))
                if looks is not None and looks < cost:
                    return plan, looks
            if cost <= most:
                break
            most *= 4

        # Or read everything, if that is quicker.
        entries = cost
        if order and not best.provides_sort:
            entries = self._unsorted(cost)  # both have to sort
        elif order and not scan.provides_sort:
            entries = cost - self._most_kept / _APART  # only the scan has to
        if best is scan or entries <= 4 * _SOME:
            return best, cost
        limit = math.ceil(_APART * entries)
        records = self.view.count(self.tree, self.check, most=limit)
        return (scan, records / _APART) if records < limit else (best, cost)

    @property
    def _most_kept(self) -> float:
        """How many records a sort keeps at most."""
        return math.inf if self.stop is None else self.stop

    def _was(self, plan: Plan, last: Plan, order: SortFields | None) -> float:
        """What a query with ``plan`` cost on average, when it was the ``last`` one."""
        seen = last.seen / max(last.runs, 1)
        if last.index is None:
            return seen / _APART
        return seen if not order or plan.provides_sort else self._sorted(seen)

    def _sorted(self, entries: float) -> float:
        """The cost of so many entries whose records have to be sorted."""
        return entries + min(entries, self._most_kept) / _APART

    def _unsorted(self, cost: float) -> float:
        """How many entries cost this much if their records have to be sorted."""
        return max(cost / (1 + 1 / _APART), cost - self._most_kept / _APART)

    def _entries(self, plan: Plan, order: SortFields | None, most: float) -> float:
        """The cost of reading all that ``plan`` leads to, with the way to each range and a
        sort. If it is ``most`` or more, it is not known how much more."""
        assert plan.index is not None
        ranges = plan.ranges
        some = ranges[:: len(ranges) // _SAMPLE + 1]
        times = len(ranges) / max(len(some), 1)
        sorts = bool(order) and not plan.provides_sort
        room = (self._unsorted(most) if sorts else most) - _SEEK * len(ranges)
        entries = 0
        for lo, hi, _ in some:
            left = room - times * entries
            if left <= 0:
                break
            entries += self.view.count(
                plan.index.tree, self.check, lo=lo, hi=hi, most=math.ceil(left / times)
            )
        if plan.candidates:
            plan.candidates[0]["entries"] = round(times * entries)
        cost = _SEEK * len(ranges) + times * entries
        return self._sorted(cost) if sorts else cost

    def _looks(self, plan: Plan, most: int) -> float | None:
        """The cost of ``plan`` until there are ``stop`` matches, or until it is through.
        ``None``: more than ``most``, or not known."""
        stop, matcher = self.stop, self.matcher_of()
        if stop is None or stop > most or matcher is None:
            return None
        tree, records = self.tree, None
        if plan.index is not None:
            tree, records = plan.index.tree, self.tree
        found = cost = 0
        for lo, hi, reverse in plan.ranges:
            while found < stop:
                if cost >= most:
                    return None
                unsure, _, sure, examined, resume = self.view.select(
                    tree,
                    lo,
                    hi,
                    reverse=reverse,
                    limit=stop - found,
                    looks=most - cost,
                    matcher=matcher,
                    docs=False,
                    records=records,
                )
                found, cost = found + sure, cost + examined
                if resume is None:
                    break
                if unsure:
                    return None
                # It has taken long, on a busy computer. That says nothing about the plan.
                lo, hi = (lo, resume) if reverse else (resume, hi)
            if found >= stop:
                break
            cost += _SEEK
        return cost if plan.index is not None else cost / _APART


def plan_query(
    found: FilterBounds,
    indexes: Iterable[IndexSpec],
    sort_fields: SortFields | None,
    hint: str | None = None,
    key: str = "_id",
    lists: Lists = frozenset(),
    *,
    trial: Trial | None = None,
    count: bool = False,
) -> Plan:
    """Choose a plan for the bounds of a filter (``extract_bounds``), an
    optional sort and an optional hint. ``key`` is the field that identifies a
    record of the collection. ``trial`` decides where the rules cannot.
    ``count``: the records are only counted, and none of them can be expired."""
    ready = [s for s in indexes if s.ready]
    id_sort = bool(sort_fields) and [p for p, _ in sort_fields or ()] == [(key,)]

    def collscan(use_bounds: bool = True) -> Plan:
        reverse = bool(id_sort and sort_fields and sort_fields[0][1] < 0)
        ranges: list[Range] = [(None, None, reverse)]
        bounds: dict[str, Any] = {}
        on_key = found.get(key)
        if use_bounds and on_key is not None and on_key.points is None and on_key.has_range:
            # A range on the key scans only that slice of the primary tree.
            ranges = (
                [] if on_key.contradiction else [(*_range_bytes(b"", on_key, 1, False), reverse)]
            )
            bounds = {key: on_key.display}
        return Plan(
            kind="COLLSCAN",
            ranges=ranges,
            provides_sort=bool(id_sort),
            reverse=reverse,
            bounds=bounds,
            exact=use_bounds and found.complete and len(bounds) == len(found),
        )

    if hint is not None:
        if hint == HINT_NATURAL:
            return collscan(use_bounds=False)  # a plain full scan
        if hint == ID_INDEX:
            keys = id_keys(found, key)
            return Plan(kind="IDHACK", keys=keys) if keys is not None else collscan()
        spec = next((s for s in ready if s.name == hint), None)
        if spec is None:
            raise ValidationError(f"hint {shown(hint)} does not name an index of this collection")
        planned = _index_plan(spec, found, sort_fields, lists, key)
        if planned is not None:
            return planned[1]
        return Plan(kind="IXSCAN", index=spec, repeats=spec.multikey)

    keys = id_keys(found, key)
    if keys is not None:
        return Plan(kind="IDHACK", keys=keys, bounds={key: found[key].display})

    scored: list[tuple[tuple[Any, ...], str, Plan]] = []
    for index in ready:
        planned = _index_plan(index, found, sort_fields, lists, key)
        if planned is not None:
            scored.append((planned[0], index.name, planned[1]))
    if not scored:
        return collscan()
    if len(scored) > 1:
        scored.sort(key=lambda item: item[:2], reverse=True)
    plans = [plan for _, _, plan in scored]
    candidates: list[dict[str, Any]] = [
        {"index": name, "score": list(score)} for score, name, _ in scored
    ]
    (full_point, equal, in_range, *_), _, chosen = scored[0]
    if count and (exact := [plan for plan in plans if plan.exact]):
        chosen = min(exact, key=lambda plan: len(plan.ranges))
    elif id_sort and not equal and not in_range:
        # An index that only delivers the sort loses to the primary order for the key.
        chosen = collscan()
    elif not full_point:
        scan = collscan()
        if trial is not None:
            for plan, candidate in zip(plans, candidates, strict=True):
                plan.candidates = [candidate]
            chosen = trial.choose(plans, scan, sort_fields)
        if sort_fields and not chosen.provides_sort:
            chosen.ordered = next((p for p in (*plans, scan) if p.provides_sort), None)
    chosen.candidates = candidates
    return chosen


# --- execution --------------------------------------------------------------------------


Accept = Callable[[bytes, dict[str, Any]], bool]
"""Whether a record (primary key, decoded record) belongs in the result."""

#: Matches read from the engine at a time: the first, and the most.
_FIRST, _MOST = 64, 4096
#: How many records it looks at for them: the first time, and the most.
_LOOKS, _MOST_LOOKS = 1024, 2**18
#: Fewer records by their keys do not gain from a matcher.
_FEW = 4
#: ``Matcher.verdicts``: the record does not match, it does, the predicate decides.
_NO, _YES, _UNSURE = 0, 1, 2


class _Parts:
    """What the engine finds in the ``ranges``, part by part: the entries that
    ``matcher`` does not rule out, their picks, the matches that were only
    counted, and how many records it looked at (see ``Snapshot.select``).

    Parts are small at first, so a reader who stops early has not paid for much
    more than it took. Each reads the same snapshot, so they fit together.

    With ``into``, all of them are wanted, and only what it does not get is returned.
    """

    __slots__ = (
        *("_batch", "_budget", "_docs", "_first", "_index", "_into", "_matcher", "_ranges"),
        *("_tree", "_view", "most"),
    )

    def __init__(
        self,
        view: Snapshot,
        tree: TreeId,
        index: IndexSpec | None,
        ranges: list[Range],
        matcher: Matcher | None,
        budget: Budget,
        most: int | None,
        batch: int | None = None,
        docs: bool = True,
        first: int = _FIRST,
        into: Grouper | Sorter | None = None,
    ) -> None:
        self._view = view
        self._tree = tree
        self._index = index
        self._ranges = ranges
        self._matcher = matcher
        self._budget = budget
        self._batch = batch
        self._first = batch or first
        self._docs = docs
        self._into = into
        #: How many matches the reader still wants (``None``: all).
        self.most = most

    def __iter__(self) -> Iterator[tuple[list[tuple[bytes, bytes]], Iterable[int], int, int]]:
        budget, index, into = self._budget, self._index, self._into
        tree, records = (self._tree, None) if index is None else (index.tree, self._tree)
        size, looks = self._first if into is None else _MOST_LOOKS, _LOOKS
        for lo, hi, reverse in self._ranges:
            while True:
                if monotonic() > budget.deadline:
                    raise budget.out_of_time()
                limit = size if self.most is None else min(size, self.most)
                rows, picks, sure, examined, resume = self._view.select(
                    tree,
                    lo,
                    hi,
                    reverse=reverse,
                    limit=limit,
                    looks=max(looks, limit) if into is None else looks,
                    matcher=self._matcher,
                    docs=self._docs,
                    records=records,
                    into=into,
                )
                yield rows, range(-1, ~len(rows), -1) if picks is None else picks, sure, examined
                if resume is None:
                    break
                if reverse:
                    hi = resume
                else:
                    lo = resume
                if self._batch is None:
                    size = min(2 * size, _MOST)
                if len(rows) + sure < limit:
                    looks = min(4 * looks, _MOST_LOOKS)


def _scanned(
    parts: _Parts,
    by_index: bool,
    accept: Accept | None,
    rest: Accept | None,
    stats: Explain,
    budget: Budget,
    decode: Decode,
) -> Iterator[Match]:
    """The accepted ones of ``parts``. A record counts as examined once those
    before it were, and those after a match only if the reader goes on."""
    for rows, picks, _, examined in parts:
        before, found = stats.records_examined, 0
        for some in batched(zip(picks, rows, strict=True), _CHECK_EVERY, strict=False):
            if monotonic() > budget.deadline:
                raise budget.out_of_time()
            for pick, (pk, raw) in some:
                doc = decode(raw)
                if pick >= 0:
                    check = rest
                else:
                    pick, check = ~pick, accept
                if check is None or check(pk, doc):
                    found += 1
                    stats.records_examined = before + pick + 1
                    if by_index:
                        stats.keys_examined = stats.records_examined
                    yield pk, raw, doc
        stats.records_examined = before + examined
        if by_index:
            stats.keys_examined = stats.records_examined
        if parts.most is not None:
            parts.most -= found


def _first(
    view: Snapshot,
    tree: TreeId,
    index: IndexSpec | None,
    span: Range,
    matcher: Matcher | None,
    accept: Accept | None,
    rest: Accept | None,
    stats: Explain,
    budget: Budget,
    decode: Decode,
) -> tuple[Match | None, Range | None]:
    """The first match in ``span``, if it is in the first part, as ``_scanned`` finds it.
    And what is left of it after that part (``None``: nothing)."""
    if monotonic() > budget.deadline:
        raise budget.out_of_time()
    lo, hi, reverse = span
    searched, records = (tree, None) if index is None else (index.tree, tree)
    rows, picks, _, examined, resume = view.select(
        *(searched, lo, hi),
        reverse=reverse,
        limit=1,
        looks=_LOOKS,
        matcher=matcher,
        records=records,
    )
    match = None
    if rows:
        [(pk, raw)] = rows
        [pick] = (-1,) if picks is None else picks
        pick, check = (pick, rest) if pick >= 0 else (~pick, accept)
        doc = decode(raw)
        if check is None or check(pk, doc):
            match = (pk, raw, doc)
    stats.records_examined += examined
    if index is not None:
        stats.keys_examined = stats.records_examined
    if resume is None:
        return match, None
    return match, (lo, resume, True) if reverse else (resume, hi, False)


def _scan_chunks(
    view: Snapshot,
    tree: TreeId,
    lo: bytes | None,
    hi: bytes | None,
    reverse: bool,
    batch: int | None,
) -> Iterator[list[tuple[bytes, bytes]]]:
    """The entries of a range in growing chunks, as ``_Parts`` reads them."""
    size = batch or _FIRST
    while True:
        rows, resume = view.chunk(tree, lo, hi, reverse=reverse, limit=size)
        if rows:
            yield rows
        if resume is None:
            return
        if reverse:
            hi = resume
        else:
            lo = resume
        if batch is None:
            size = min(size * 2, _MOST)


def _keys(view: Snapshot, plan: Plan, stats: Explain, batch: int | None) -> Iterator[list[bytes]]:
    """The primary keys that ``plan`` leads to, each of them once."""
    index = plan.index
    if index is None:
        yield plan.keys or []
        return
    seen: set[bytes] = set()
    for lo, hi, reverse in plan.ranges:
        for entries in _scan_chunks(view, index.tree, lo, hi, reverse, batch):
            stats.keys_examined += len(entries)
            fresh = [pk for pk in dict.fromkeys(pk for _, pk in entries) if pk not in seen]
            seen.update(fresh)
            yield fresh


def _by_keys(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    accept: Accept | None,
    rest: Accept | None,
    matcher_of: Callable[[], Matcher | None] | None,
    stats: Explain,
    budget: Budget,
    decode: Decode,
    docs: bool,
    batch: int | None,
    most: int | None,
) -> Iterator[Match]:
    """The accepted ones of the records whose keys ``plan`` gives, or finds in an
    index that can have several entries for one record. Without ``docs``, those
    that match for sure come undecoded: their record is ``UNREAD``."""
    size = batch or (_FIRST if most is None else min(_FIRST, most))
    for keys in _keys(view, plan, stats, batch):
        matcher = matcher_of() if matcher_of is not None and len(keys) > _FEW else None
        start = 0
        while start < len(keys):
            some = keys[start : start + size]
            raws = view.get_many(tree, some)  # it can stop before the last one
            start += len(raws)
            if plan.index is None:
                stats.keys_examined += len(raws)
            if batch is None:
                size = min(2 * size, _MOST)
            verdicts = repeat(_UNSURE) if matcher is None else matcher.verdicts(raws)
            for few in batched(zip(some, raws, verdicts, strict=False), _CHECK_EVERY, strict=False):
                if monotonic() > budget.deadline:
                    raise budget.out_of_time()
                for pk, raw, verdict in few:
                    if raw is None:
                        continue
                    stats.records_examined += 1
                    if verdict == _NO:
                        continue
                    check = accept if verdict == _UNSURE else rest
                    if check is None and not docs:
                        yield pk, raw, UNREAD
                        continue
                    doc = decode(raw)
                    if check is None or check(pk, doc):
                        yield pk, raw, doc


#: The record of a match that was counted, not decoded (``count_matches``).
UNREAD: dict[str, Any] = {}


Shape = Literal["dict", "record"]
"""What the reader of a query gets: dicts, or a :class:`Record` for each."""
Decode = Callable[[bytes], dict[str, Any]]


def decoding(
    projection: Projection | None,
    read: Iterable[str],
    order: SortFields | None = None,
    expiring: Sequence[IndexSpec] = (),
    shape: Shape = "dict",
) -> tuple[Decode, Callable[[dict[str, Any]], Any] | None]:
    """How a query decodes each record, and what makes of that what its reader gets
    (``None``: it has it already).

    It decodes the top-level fields that its projection looks at, and those that
    its filter (``Compiled.fields``), its sort and the expiry of records read (M6
    design, step 8)."""
    if projection is None:
        return _decoder(_NO_NAMES, False, shape).decode, None
    names, keep = projection.names, projection.keep
    used = set(read)
    if order:
        used.update(parts[0] for parts, _ in order)
    for spec in expiring:
        used.add(split_path(spec.fields[0][0])[0])
    # What the query itself needs besides.
    more = used - names if keep else used & names
    fields = names
    if more:
        fields = names | more if keep else names - more
    if projection.flat:
        decode = _decoder(fields, keep, shape).decode
        return decode, _decoder(names, keep, shape).pick if more else None
    project = projection.project
    decode = _decoder(fields, keep, "dict").decode
    return decode, project if shape == "dict" else lambda doc: as_record(project(doc))


_NO_NAMES: frozenset[str] = frozenset()


def list_decoder(projection: Projection | None, shape: Shape) -> Decoder | None:
    """What makes of records what their reader gets, if there is nothing else to do with
    each of them."""
    if projection is None:
        return _decoder(_NO_NAMES, False, shape)
    return _decoder(projection.names, projection.keep, shape) if projection.flat else None


@lru_cache(maxsize=512)
def _decoder(names: frozenset[str], keep: bool, shape: Shape) -> Decoder:
    return Decoder(names, keep, shape)


Position = tuple[tuple[bytes, ...], bytes]
"""A place in a sorted result: the sort key of a record, and its primary key."""


def _run_of(plan: Plan, key: tuple[bytes, ...]) -> list[bytes]:
    """What the entries of all records with the sort key ``key`` begin with, field by
    field."""
    return [
        part if isinstance(part, bytes) else invert(key[part]) if plan.reverse else key[part]
        for part in plan.place
    ]


def _seek(plan: Plan, after: Position) -> tuple[Plan, bool]:
    """``plan`` without what comes before the position ``after``, so that the cost of
    a page does not grow with its number. Also whether that is exact: otherwise,
    there can be records in the first part that do not come after it.

    A plan that does not provide the order stays as it is."""
    if not plan.provides_sort:
        return plan, False
    key, pk = after
    index = plan.index
    #: The entries of the records that are equal to the last one go from ``run`` to
    #: ``end``. ``start`` is the first one that can come after it.
    values = [pk] if index is None else _run_of(plan, key)
    run = b"".join(values)
    end = run + _TOP
    alone = index is None or len(values) > len(index.fields)  # the sort has the key, too
    start = None
    if alone:
        start = run + b"\x00"
    elif plan.covers and not (index and index.unique and NOTHING.isdisjoint(values)):
        start = run + pk + b"\x00"
    ranges: list[Range] = []
    for lo, hi, reverse in plan.ranges:
        below, above = hi is not None and hi <= run, lo is not None and lo >= end
        if below if plan.reverse else above:
            ranges.append((lo, hi, reverse))  # it comes later
        elif below or above:
            continue  # it came before
        elif not reverse:
            ranges.append((max(lo or b"", start or run), hi, False))
        elif start is None:
            ranges.append((lo, end if hi is None else min(hi, end), True))
        else:
            if not alone:  # in primary-key order: what is left of them, forwards
                ranges.append((start, end, False))
            ranges.append((lo, run, True))
    ranges = [part for part in ranges if part[0] is None or part[1] is None or part[0] < part[1]]
    return replace(plan, ranges=ranges), start is not None


#: Records with equal sort keys, read backwards, that are put in order in memory. If
#: there are more, it is quicker to read them again forwards.
_LONG_RUN = 256


def _long_run(stop: int | None) -> int:
    return _LONG_RUN if stop is None else min(_LONG_RUN, max(stop, 16))


def _newest_first(
    plan: Plan,
    read: Callable[[Range, int | None], Iterator[Match]],
    key: SortKey,
    stop: int | None,
) -> Iterator[Match]:
    """The matches of a plan that goes backwards, and ``covers`` the order. Those with
    equal sort keys come in primary-key order, as they stand in the index forwards.
    ``read`` gives those of a part of it. The caller takes ``stop`` at most (``None``:
    all)."""
    long = _long_run(stop)
    given = 0
    waiting = plan.ranges[::-1]
    while waiting:
        part = waiting.pop()
        if not part[2]:  # equal ones, forwards
            for match in read(part, None if stop is None else stop - given):
                given += 1
                yield match
            continue
        run: list[Match] = []
        run_key: tuple[bytes, ...] | None = None
        held = 0
        for match in read(part, None):
            k = key(match[2])
            if k != run_key:
                run.sort(key=_PK)
                yield from run
                given += len(run)
                run, run_key, held = [], k, 0
            run.append(match)
            held += len(match[1])
            if len(run) > long or (held > CHUNK_BYTES and len(run) > 1):
                begin = b"".join(_run_of(plan, k))
                waiting += [(part[0], begin, True), (begin, begin + _TOP, False)]
                run = []
                break
        run.sort(key=_PK)
        yield from run
        given += len(run)


def _regroup(
    source: Iterator[Match], key: SortKey, stop: int | None, budget: Budget
) -> Iterator[Match]:
    """Emit runs of equal sort keys in ``_id`` order, as a stable sort would.
    The caller reads ``stop`` matches at most (``None``: all)."""
    run: list[Match] = []
    run_key: tuple[bytes, ...] | None = None
    held = 0
    for match in source:
        k = key(match[2])
        if run and k != run_key:
            run.sort(key=_PK)
            yield from run
            if stop is not None and (stop := stop - len(run)) <= 0:
                return
            run, held = [], 0
        run_key = k
        run.append(match)
        held += len(match[1])
        full = held > budget.memory
        if stop is not None and len(run) > stop and (full or len(run) >= 2 * stop + 64):
            # Only the first ``stop`` can matter, so a long run stays small.
            run.sort(key=_PK)
            del run[stop:]
            held = sum(len(m[1]) for m in run)
        if held > budget.memory:
            raise budget.out_of_memory("sorting")
    run.sort(key=_PK)
    yield from run


def _sorted(source: Iterator[Match], key: SortKey, stop: int | None, budget: Budget) -> list[Match]:
    """``source`` in the order of ``key``: all of it, or the first ``stop``.
    Ties go in primary-key order, because the result must not depend on the
    order the plan happened to read the records in."""

    def order(match: Match) -> tuple[tuple[bytes, ...], bytes]:
        return key(match[2]), match[0]

    held, memory = 0, budget.memory
    if stop is None:
        rows: list[Match] = []
        for match in source:
            rows.append(match)
            held += len(match[1])
            if held > memory:
                raise budget.out_of_memory("sorting")
        rows.sort(key=order)
        return rows
    # A heap of the first ``stop`` so far, with the last of them on top.
    first: list[tuple[tuple[tuple[bytes, ...], bytes], Match]] = []
    for match in source:
        k = order(match)
        if len(first) < stop:
            heapq.heappush_max(first, (k, match))
        elif k < first[0][0]:
            _, dropped = heapq.heapreplace_max(first, (k, match))
            held -= len(dropped[1])
        else:
            continue
        held += len(match[1])
        if held > memory:
            raise budget.out_of_memory("sorting")
    first.sort(key=itemgetter(0))
    return [match for _, match in first]


def sorts_stored(plan: Plan, order: SortFields | None) -> bool:
    """Whether the records that ``plan`` leads to have to be sorted, and a ``Sorter`` can do
    it, if none of them can expire: each has to come once."""
    return (
        order is not None and not plan.provides_sort and plan.kind != "IDHACK" and not plan.repeats
    )


def _handed_out(sorter: Sorter, decode: Decode) -> Iterator[Match]:
    """What ``sorter`` has, in its order."""
    while rows := sorter.rows(_FIRST):
        for pk, raw in rows:
            yield pk, raw, decode(raw)


def _stored_in_order(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    pred: Predicate,
    order: SortFields,
    skip: int,
    limit: int | None,
    after: Position | None,
    matcher: Matcher | None,
    budget: Budget,
    stats: Explain,
    decode: Decode,
) -> Sorter:
    """``_sorted()`` of what ``plan`` leads to, without decoding it: the engine gives the
    records that match to a ``Sorter``. Those that come back are for Python, which has to
    decide whether they match, or what their place is."""
    place = None if after is None else b"".join(after[0]) + after[1]
    sorter = Sorter(order, skip + limit if limit else None, budget.memory, place)
    key = compile_sort(order)
    into = sorter if pred is always or matcher is not None else None
    parts = _Parts(view, tree, plan.index, plan.ranges, matcher, budget, None, into=into)
    for rows, picks, _, examined in parts:
        for some in batched(zip(picks, rows, strict=True), _CHECK_EVERY, strict=False):
            if monotonic() > budget.deadline:
                raise budget.out_of_time()
            for pick, (pk, raw) in some:
                if pick < 0 and not pred(decode(raw)):
                    continue
                if not sorter.take(pk, raw):
                    sorter.put(b"".join(key(decode(raw))), pk, raw)
        if sorter.full:
            raise budget.out_of_memory("sorting")
        stats.records_examined += examined
        if plan.index is not None:
            stats.keys_examined = stats.records_examined
    sorter.finish(skip)
    return sorter


#: Records that are read and decoded together for a list, at most.
_LIST = 1024


class Rest(NamedTuple):
    """What is left of a query."""

    ranges: list[Range]
    skip: int
    limit: int | None


def in_order(plan: Plan, sort_fields: SortFields | None) -> bool:
    """Whether ``plan`` leads to the records in the order that is asked for, and to each
    of them once: nothing is left to do but to read them."""
    if plan.kind == "IDHACK" or plan.repeats:
        return False
    return not sort_fields or (
        plan.provides_sort and (plan.kind != "IXSCAN" or plan.ties_in_pk_order)
    )


def whole_lists(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    skip: int,
    limit: int | None,
    budget: Budget,
    stats: Explain,
    matcher: Matcher | None,
    decoder: Decoder,
    size: int,
    grow: bool = True,
) -> Generator[tuple[list[dict[str, Any]], Match], None, Rest | None]:
    """``execute()`` for somebody who wants all matches and not one after the other: they
    come in lists, each with its last match. The engine decodes them, so that
    Python does nothing for each one. ``plan`` is ``in_order()``. Without a ``matcher``,
    all its entries match. The first list has ``size`` records, and with ``grow`` the next
    ones have more.

    Returns what is left for ``execute()`` if Python has to decide on some of them."""
    index = plan.index
    searched, records = (tree, None) if index is None else (index.tree, tree)
    limit, looks = limit or None, _LOOKS
    done = True
    try:
        for number, (lo, hi, reverse) in enumerate(plan.ranges):
            while True:
                if monotonic() > budget.deadline:
                    raise budget.out_of_time()
                last = None
                if skip:
                    most = min(skip, _MOST)
                    rows, _, found, examined, resume = view.select(
                        searched,
                        lo,
                        hi,
                        reverse=reverse,
                        limit=most,
                        looks=max(looks, most),
                        matcher=matcher or _EVERY,
                        docs=False,
                        records=records,
                    )
                    left = bool(rows)
                    docs: list[dict[str, Any]] = []
                else:
                    most = size if limit is None else min(size, limit)
                    part = view.documents(
                        searched,
                        lo,
                        hi,
                        reverse=reverse,
                        limit=most,
                        looks=max(looks, most),
                        matcher=matcher,
                        records=records,
                        decoder=decoder,
                    )
                    left = part is None
                    if part is not None:
                        docs, last, examined, resume = part
                        found = len(docs)
                        if grow:
                            size = min(4 * size, _LIST)
                if left:
                    done = False
                    return Rest([(lo, hi, reverse), *plan.ranges[number + 1 :]], skip, limit)
                stats.records_examined += examined
                if index is not None:
                    stats.keys_examined = stats.records_examined
                if last is None:
                    skip -= found
                else:
                    stats.returned += found
                    yield docs, (*last, docs[-1])
                    if limit is not None:
                        limit -= found
                        if not limit:
                            return None
                if resume is None:
                    break
                if reverse:
                    hi = resume
                else:
                    lo = resume
                if found < most:
                    looks = min(4 * looks, _MOST_LOOKS)
        return None
    except NotAtOnce:
        done = False  # a thread begins it again
        raise
    finally:
        if done:
            plan.ran(stats)


def sorted_lists(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    pred: Predicate,
    order: SortFields,
    skip: int,
    limit: int | None,
    after: Position | None,
    budget: Budget,
    stats: Explain,
    matcher: Matcher | None,
    decode: Decode,
    decoder: Decoder,
    size: int,
    grow: bool = True,
) -> Generator[tuple[list[dict[str, Any]], Match], None, Rest | None]:
    """``whole_lists()`` of records that ``plan`` does not lead to in order, if a ``Sorter``
    can put them in order (``sorts_stored()``). ``decode`` is for what the filter and the
    order read, ``decoder`` for the reader.

    If they do not fit into memory, all of it is left for ``execute()``, and the other
    plan."""
    done = True
    try:
        try:
            sorter = _stored_in_order(
                *(view, tree, plan, pred, order, skip, limit, after),
                *(matcher, budget, stats, decode),
            )
        except ResourceLimitExceeded:
            if plan.ordered is None or monotonic() > budget.deadline:
                raise
            plan.too_large = True
            return Rest(plan.ranges, skip, limit)
        while True:
            docs, last = sorter.documents(size, decoder)
            if last is None:
                return None
            stats.returned += len(docs)
            yield docs, (*last, docs[-1])
            if grow:
                size = min(4 * size, _LIST)
    except NotAtOnce:
        done = False  # a thread begins it again
        raise
    finally:
        if done:
            plan.ran(stats)


def execute(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    pred: Predicate,
    sort_fields: SortFields | None,
    skip: int,
    limit: int | None,
    budget: Budget,
    stats: Explain | None = None,
    after: Position | None = None,
    *,
    alive: Predicate | None = None,
    matcher_of: Callable[[], Matcher | None] | None = None,
    decode: Decode = decode_record,
    batch: int | None = None,
    ranges: list[Range] | None = None,
) -> Generator[Match]:
    """Run ``plan``, within ``budget``; ``limit=None`` or ``0`` means no limit.

    ``pred`` is the filter. ``alive``, if given, must accept a record too
    (records that expire). ``matcher_of`` gives the matcher of stored records
    for the same filter as ``pred``. ``decode`` (from ``decoding``) makes each
    record of its bytes.

    ``after`` (keyset pagination) keeps only records whose (sort key, primary
    key) comes after it; ``sort_fields`` must be set when it is given.

    ``batch``: matches read from the engine at a time (``batch_size()`` of a
    cursor); by default 64, doubling up to 4,096.

    ``ranges``: those of ``plan`` that are left, if ``whole_lists()`` has read others.
    """
    if plan.too_large and plan.ordered is not None:
        plan, ranges = plan.ordered, None
        if stats is not None:
            _describe(stats, plan, sort_fields)
    stats = stats if stats is not None else explain_of(plan, sort_fields)
    if budget.stats is None:
        budget.stats = stats
    key = compile_sort(sort_fields) if sort_fields else None
    asked = plan
    if after is not None:
        assert key is not None, "pagination needs a sort"
        plan, exact = _seek(plan, after)
        if exact:
            after = None
    if ranges is None:
        ranges = plan.ranges
    rest = _rest_of(alive, key, after)
    accept = _accepting(pred, rest)
    stop = skip + limit if limit else None
    in_memory_sort = key is not None and not plan.provides_sort
    regroup = (
        key is not None
        and not in_memory_sort
        and plan.kind == "IXSCAN"
        and not plan.ties_in_pk_order
    )
    most = None if in_memory_sort or regroup else stop
    stored = in_memory_sort and alive is None and sorts_stored(plan, sort_fields)
    source: Iterator[Match]
    if stored:
        source = iter(())
    elif plan.kind == "IDHACK" or plan.repeats:
        source = _by_keys(
            view, tree, plan, accept, rest, matcher_of, stats, budget, decode, True, batch, most
        )
    else:
        matcher = None if matcher_of is None else matcher_of()
        if most == 1 and batch is None and len(ranges) == 1:
            # What most queries for one record need is the first part, or nothing.
            match, left = _first(
                view, tree, plan.index, ranges[0], matcher, accept, rest, stats, budget, decode
            )
            if match is not None:
                stats.returned += 1
                asked.ran(stats)
                yield match
                return
            if left is None:
                asked.ran(stats)
                return
            ranges = [left]

        def read(ranges: list[Range], most: int | None, first: int = _FIRST) -> Iterator[Match]:
            index = plan.index
            parts = _Parts(view, tree, index, ranges, matcher, budget, most, batch, first=first)
            return _scanned(parts, index is not None, accept, rest, stats, budget, decode)

        if regroup and plan.reverse and plan.covers:
            assert key is not None
            first = min(_FIRST, _long_run(stop) + 1)
            source = _newest_first(plan, lambda part, most: read([part], most, first), key, stop)
            regroup = False
        else:
            source = read(ranges, most)
    done = True
    try:
        if in_memory_sort:
            assert key is not None
            result: Iterator[Match]
            try:
                if stored:
                    assert sort_fields is not None
                    matcher = None if matcher_of is None else matcher_of()
                    sorter = _stored_in_order(
                        *(view, tree, plan, pred, sort_fields, skip, limit, after),
                        *(matcher, budget, stats, decode),
                    )
                    result = _handed_out(sorter, decode)
                else:
                    result = iter(_sorted(source, key, stop, budget)[skip:])
            except ResourceLimitExceeded:
                if plan.ordered is None or monotonic() > budget.deadline:
                    raise
                plan.too_large = True  # so the other plan does it
                yield from execute(
                    view,
                    tree,
                    plan,
                    pred,
                    sort_fields,
                    skip,
                    limit,
                    budget,
                    stats,
                    after,
                    alive=alive,
                    matcher_of=matcher_of,
                    decode=decode,
                    batch=batch,
                )
                return
        else:
            if regroup:
                assert key is not None
                source = _regroup(source, key, stop, budget)
            result = islice(source, skip, stop)
        for match in result:
            stats.returned += 1
            yield match
    except NotAtOnce:
        done = False  # a thread begins it again
        raise
    finally:
        if done:
            asked.ran(stats)


#: It matches every record.
_EVERY = Matcher(("and", []))


def count_matches(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    pred: Predicate,
    skip: int,
    limit: int | None,
    budget: Budget,
    *,
    alive: Predicate | None = None,
    matcher_of: Callable[[], Matcher | None] | None = None,
    decode: Decode = decode_record,
) -> int:
    """How many records ``execute`` finds. Those that match for sure are counted
    where they lie."""
    stats = explain_of(plan)
    if budget.stats is None:
        budget.stats = stats
    rest = _rest_of(alive, None, None)
    accept = _accepting(pred, rest)
    stop = skip + limit if limit else None
    found = 0
    if plan.exact and rest is None:
        searched = tree if plan.index is None else plan.index.tree
        for lo, hi, _ in plan.ranges:
            budget.check()
            most = None if stop is None else stop - found
            found += view.count(searched, budget.check, lo=lo, hi=hi, most=most)
            if found == stop:
                break
        stats.keys_examined = found
    elif plan.kind == "IDHACK" or plan.repeats:
        matches = _by_keys(
            view, tree, plan, accept, rest, matcher_of, stats, budget, decode, False, None, stop
        )
        found = sum(1 for _ in islice(matches, stop))
    else:
        by_index = plan.index is not None
        matcher = _EVERY if pred is always else None if matcher_of is None else matcher_of()
        parts = _Parts(
            view, tree, plan.index, plan.ranges, matcher, budget, stop, docs=rest is not None
        )
        if rest is not None:
            matches = _scanned(parts, by_index, accept, rest, stats, budget, decode)
            found = sum(1 for _ in islice(matches, stop))
        else:
            for rows, _, sure, examined in parts:
                found += sure
                for some in batched(rows, _CHECK_EVERY, strict=False):
                    if monotonic() > budget.deadline:
                        raise budget.out_of_time()
                    found += sum(1 for _, raw in some if pred(decode(raw)))
                stats.records_examined += examined
                if by_index:
                    stats.keys_examined = stats.records_examined
                if stop is not None:
                    parts.most = stop - found
                    if not parts.most:
                        break
    if not plan.exact:
        plan.ran(stats)
    stats.returned = max(found - skip, 0)
    return stats.returned


def give_matches(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    pred: Predicate,
    grouper: Grouper,
    budget: Budget,
    *,
    alive: Predicate | None = None,
    matcher_of: Callable[[], Matcher | None] | None = None,
    decode: Decode = decode_record,
) -> bool:
    """Give the records that ``execute`` finds to ``grouper``, in the same order. Those
    that match for sure are not even copied. ``False``: it has given up."""
    stats = explain_of(plan)
    first = budget.stats is None
    if first:
        budget.stats = stats
    rest = _rest_of(alive, None, None)
    accept = _accepting(pred, rest)
    given = True
    if plan.kind == "IDHACK" or plan.repeats:
        matches = _by_keys(
            view, tree, plan, accept, rest, matcher_of, stats, budget, decode, False, None, None
        )
        for some in batched(matches, _FIRST, strict=False):
            given = grouper.take([raw for _, raw, _ in some])
            if not given:
                break
    else:
        by_index = plan.index is not None
        matcher = None if pred is always or matcher_of is None else matcher_of()
        # If each record needs a look from Python, the engine cannot give it any.
        into = grouper if rest is None and (pred is always or matcher is not None) else None
        parts = _Parts(view, tree, plan.index, plan.ranges, matcher, budget, None, into=into)
        for rows, picks, _, examined in parts:
            raws = []
            for few in batched(zip(picks, rows, strict=True), _CHECK_EVERY, strict=False):
                if monotonic() > budget.deadline:
                    raise budget.out_of_time()
                for pick, (pk, raw) in few:
                    check = accept if pick < 0 else rest
                    if check is None or check(pk, decode(raw)):
                        raws.append(raw)
            given = grouper.take(raws)
            if not given:
                break
            stats.records_examined += examined
            if by_index:
                stats.keys_examined = stats.records_examined
    if given and grouper.finish():
        plan.ran(stats)
        stats.returned = grouper.taken
        return True
    if first:
        budget.stats = None  # the next try counts
    return False


def _accepting(pred: Predicate, rest: Accept | None) -> Accept | None:
    """What a record needs: to match the filter, and ``rest``. ``None``: nothing."""
    if pred is always:
        return rest
    if rest is None:
        return lambda pk, doc: pred(doc)
    return lambda pk, doc: pred(doc) and rest(pk, doc)


def _rest_of(
    alive: Predicate | None,
    key: SortKey | None,
    after: Position | None,
) -> Accept | None:
    """What a record needs besides the filter: to be alive, and to come
    after ``after``. ``None``: nothing."""
    if after is None:
        if alive is None:
            return None
        return lambda pk, doc: alive(doc)
    assert key is not None
    if alive is None:
        return lambda pk, doc: (key(doc), pk) > after
    return lambda pk, doc: alive(doc) and (key(doc), pk) > after


def explain_of(plan: Plan, sort_fields: SortFields | None = None) -> Explain:
    stats = Explain(plan.kind, None, {}, False, False)
    _describe(stats, plan, sort_fields)
    stats.candidates = plan.candidates
    return stats


def _describe(stats: Explain, plan: Plan, sort_fields: SortFields | None) -> None:
    stats.plan = plan.kind
    if plan.index is not None:
        stats.winning_index = plan.index.name
    else:
        stats.winning_index = ID_INDEX if plan.kind == "IDHACK" else None
    stats.bounds = plan.bounds
    stats.reverse = plan.reverse
    stats.sort_in_memory = bool(sort_fields) and not plan.provides_sort
