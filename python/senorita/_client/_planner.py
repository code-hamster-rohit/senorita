"""Query planning and execution (plan section 8.10; rule-based in M2).

The planner only decides *where to look*. Every record it fetches is checked
against the whole filter again, so a plan may look in more places than
needed, but it must never skip a record that matches.

Plans, best first:

``IDHACK``   point lookups of ``_id`` values in the primary tree
``IXSCAN``   ranges of one secondary index, then fetch each record
``COLLSCAN`` the whole primary tree, in ``_id`` order

Index choice ranks: a unique index matched on every field, the longest
equality prefix, a range on the next field, delivering the requested sort.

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
import re
import string
import sys
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence, Set
from dataclasses import dataclass, field, replace
from functools import lru_cache
from itertools import batched, islice, repeat
from operator import itemgetter
from time import monotonic
from typing import Any, Literal

from .._codec import NaivePolicy, decode_record
from .._core import Decoder, Matcher, as_record
from .._keys import K_LIST, K_NAN, K_NULL, K_POS_INF, encode_key, invert
from .._query import Predicate, always, compile_sort, filter_spec
from .._query.limits import Budget
from .._query.operators import Literal as LiteralValue
from .._query.operators import Trusted, operators_in, unwrap
from .._query.paths import split_path
from .._query.shape import Projection, SortKey
from ..errors import ValidationError, shown
from ..storage import Snapshot, TreeId
from ._indexes import ID_INDEX, NOTHING, IndexSpec

__all__ = [
    "HINT_NATURAL",
    "Bounds",
    "Explain",
    "Plan",
    "count_matches",
    "execute",
    "extract_bounds",
    "plan_query",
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
    #: The indexes that could serve it, with the scores by which one was chosen.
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


def extract_bounds(spec: Mapping[str, Any] | None, naive: NaivePolicy) -> dict[str, Bounds]:
    """Per-field equality points and ranges from the top level and ``$and``.

    ``spec`` has been through ``compile_filter()``, which refuses operators
    that the cluster's ``strict_values`` does not allow."""
    out: dict[str, Bounds] = {}
    if spec:
        _visit(spec, out, naive)
    return out


# Plain functions, not closures: a recursive closure refers to itself, and
# every query would leave a reference cycle for the garbage collector.


def _bounds_of(out: dict[str, Bounds], path: str) -> Bounds:
    found = out.get(path)
    if found is None:
        found = out[path] = Bounds()
    return found


def _equal(out: dict[str, Bounds], path: str, value: Any, naive: NaivePolicy) -> None:
    if isinstance(value, re.Pattern):
        _beginning(out, path, value, None)
    if _is_listy(value) or isinstance(value, re.Pattern):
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


def _beginning(out: dict[str, Bounds], path: str, pattern: Any, options: Any) -> None:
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


def _visit(node: Mapping[str, Any], out: dict[str, Bounds], naive: NaivePolicy) -> None:
    for name, cond in node.items():
        if name == "$and":
            for sub in cond:
                _visit(sub if type(sub) is dict else filter_spec(sub), out, naive)
            continue
        if name.startswith("$"):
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
            elif op == "$eq":
                _equal(out, name, value, naive)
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


def _sort_order(spec: IndexSpec, constant: set[str], sort_fields: SortFields | None) -> bool | None:
    """``False``/``True`` (forward/reverse) if scanning ``spec`` yields the
    requested order; ``None`` if it does not."""
    if not sort_fields or spec.multikey:
        return None
    paths = [p for p, _ in spec.fields]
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
        relative = direction * spec.fields[i][1]
        if flip is None:
            flip = relative
        elif flip != relative:
            return None
        i += 1
    return flip == -1


def _covers_index(spec: IndexSpec, constant: set[str], sort_fields: SortFields) -> bool:
    """True if every index field is pinned to one value or is a sort field.

    Index keys end with the primary key, so a forward scan of such an index
    returns records with equal sort keys in primary-key order already.
    """
    sorted_paths = {".".join(parts) for parts, _ in sort_fields}
    return all(path in constant or path in sorted_paths for path, _ in spec.fields)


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
    spec: IndexSpec, found: dict[str, Bounds], sort_fields: SortFields | None, lists: Lists
) -> tuple[tuple[Any, ...], Plan] | None:
    eq: list[tuple[str, int, list[bytes]]] = []
    range_field: tuple[str, int, Bounds] | None = None
    combos = 1
    for path, direction in spec.fields:
        b = found.get(path)
        points = None if b is None else b.keys(spec, path, lists)
        if points is not None:
            if combos * max(len(points), 1) > _MAX_POINT_COMBOS:
                break
            combos *= max(len(points), 1)
            eq.append((path, direction, [_component(k, direction) for k in points]))
            continue
        if b is not None and b.has_range:
            if b.contradiction and not spec.multikey:
                eq.append((path, direction, []))  # nothing can match
            else:
                range_field = (path, direction, b)
        break

    constant = {path for path, _, pts in eq if len(pts) == 1}
    order = _sort_order(spec, constant, sort_fields)
    if not eq and range_field is None and order is None:
        return None

    points_of = [sorted(pts) if len(pts) > 1 else pts for _, _, pts in eq]
    # In a unique index, records without one of the values are the only ones
    # that share an entry's values (``_indexes.py``).
    single = spec.unique and all(NOTHING.isdisjoint(pts) for pts in points_of)
    in_pk_order = (
        order is not None and sort_fields is not None and _covers_index(spec, constant, sort_fields)
    )
    free = len(spec.fields) - len(eq)
    if order and in_pk_order:
        # Read backwards, records with equal values come in the wrong order, but
        # not if all of them can be read forwards.
        in_pk_order = free == 0 or (free == 1 and single)

    ranges: list[Range] = []
    combos_of = itertools.product(*points_of)
    prefixes = points_of[0] if len(points_of) == 1 else map(b"".join, combos_of)
    for prefix in prefixes:
        lo: bytes | None = None
        hi: bytes | None = None  # without a prefix and a range, the whole index
        if range_field is not None:
            _, direction, b = range_field
            lo, hi = _range_bytes(prefix, b, direction, spec.multikey)
        elif prefix:
            lo, hi = prefix, prefix + _TOP
        if order and in_pk_order:
            ranges += _backwards(lo, hi, prefix, spec.fields[-1][1] if free else 0)
        else:
            ranges.append((lo, hi, bool(order)))
    if order:
        ranges.reverse()

    full_point = single and free == 0 and combos == 1
    score = (full_point, len(eq), range_field is not None, order is not None, -len(spec.fields))
    bounds = {path: found[path].display for path, _, _ in eq if path in found}
    if range_field is not None:
        bounds[range_field[0]] = range_field[2].display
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
    )


def plan_query(
    found: dict[str, Bounds],
    indexes: Iterable[IndexSpec],
    sort_fields: SortFields | None,
    hint: str | None = None,
    key: str = "_id",
    lists: Lists = frozenset(),
) -> Plan:
    """Choose a plan for the bounds of a filter (``extract_bounds``), an
    optional sort and an optional hint. ``key`` is the field that identifies a
    record of the collection."""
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
        )

    if hint is not None:
        if hint == HINT_NATURAL:
            return collscan(use_bounds=False)  # a plain full scan
        if hint == ID_INDEX:
            keys = id_keys(found, key)
            return Plan(kind="IDHACK", keys=keys) if keys is not None else collscan()
        chosen = next((s for s in ready if s.name == hint), None)
        if chosen is None:
            raise ValidationError(f"hint {shown(hint)} does not name an index of this collection")
        planned = _index_plan(chosen, found, sort_fields, lists)
        if planned is not None:
            return planned[1]
        return Plan(kind="IXSCAN", index=chosen, repeats=chosen.multikey)

    keys = id_keys(found, key)
    if keys is not None:
        return Plan(kind="IDHACK", keys=keys, bounds={key: found[key].display})

    scored: list[tuple[tuple[Any, ...], str, Plan]] = []
    for index in ready:
        planned = _index_plan(index, found, sort_fields, lists)
        if planned is not None:
            scored.append((planned[0], index.name, planned[1]))
    candidates = [{"index": name, "score": list(score)} for score, name, _ in scored]
    if not scored:
        plan = collscan()
    else:
        best = scored[0] if len(scored) == 1 else max(scored, key=lambda item: item[:2])
        # An index that only delivers the sort loses to the primary order for the key.
        plan = collscan() if id_sort and not best[0][1] and not best[0][2] else best[2]
    plan.candidates = candidates
    return plan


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
    """What the engine finds in the ranges of ``plan``, part by part: the entries
    that ``matcher`` does not rule out, their picks, the matches that were only
    counted, and how many records it looked at (see ``Snapshot.select``).

    Parts are small at first, so a reader who stops early has not paid for much
    more than it took. Each reads the same snapshot, so they fit together.
    """

    __slots__ = ("_batch", "_budget", "_docs", "_matcher", "_plan", "_tree", "_view", "most")

    def __init__(
        self,
        view: Snapshot,
        tree: TreeId,
        plan: Plan,
        matcher: Matcher | None,
        budget: Budget,
        most: int | None,
        batch: int | None = None,
        docs: bool = True,
    ) -> None:
        self._view = view
        self._tree = tree
        self._plan = plan
        self._matcher = matcher
        self._budget = budget
        self._batch = batch
        self._docs = docs
        #: How many matches the reader still wants (``None``: all).
        self.most = most

    def __iter__(self) -> Iterator[tuple[list[tuple[bytes, bytes]], Iterable[int], int, int]]:
        budget, index = self._budget, self._plan.index
        tree, records = (self._tree, None) if index is None else (index.tree, self._tree)
        size, looks = self._batch or _FIRST, _LOOKS
        for lo, hi, reverse in self._plan.ranges:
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
                    looks=max(looks, limit),
                    matcher=self._matcher,
                    docs=self._docs,
                    records=records,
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


@lru_cache(maxsize=512)
def _decoder(names: frozenset[str], keep: bool, shape: Shape) -> Decoder:
    return Decoder(names, keep, shape)


def _seek(plan: Plan, sort_fields: SortFields | None, pk: bytes) -> Plan:
    """For pages in ``_id`` order, start the primary-tree scan right after ``pk``
    (O(log n)) instead of reading and discarding earlier records."""
    if plan.kind != "COLLSCAN" or not plan.provides_sort or not sort_fields:
        return plan
    ranges: list[Range] = []
    for lo, hi, reverse in plan.ranges:
        if reverse:
            hi = pk if hi is None else min(hi, pk)
        else:
            start = pk + b"\x00"  # the smallest key after pk
            lo = start if lo is None else max(lo, start)
        if lo is None or hi is None or lo < hi:
            ranges.append((lo, hi, reverse))
    return replace(plan, ranges=ranges)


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
    after: tuple[tuple[bytes, ...], bytes] | None = None,
    *,
    alive: Predicate | None = None,
    matcher_of: Callable[[], Matcher | None] | None = None,
    decode: Decode = decode_record,
    batch: int | None = None,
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
    """
    stats = stats if stats is not None else explain_of(plan, sort_fields)
    if budget.stats is None:
        budget.stats = stats
    key = compile_sort(sort_fields) if sort_fields else None
    if after is not None:
        assert key is not None, "pagination needs a sort"
        plan = _seek(plan, sort_fields, after[1])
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
    source: Iterator[Match]
    if plan.kind == "IDHACK" or plan.repeats:
        source = _by_keys(
            view, tree, plan, accept, rest, matcher_of, stats, budget, decode, True, batch, most
        )
    else:
        matcher = None if matcher_of is None else matcher_of()
        parts = _Parts(view, tree, plan, matcher, budget, most, batch)
        source = _scanned(parts, plan.index is not None, accept, rest, stats, budget, decode)
    if in_memory_sort:
        assert key is not None
        result: Iterator[Match] = iter(_sorted(source, key, stop, budget)[skip:])
    else:
        if regroup:
            assert key is not None
            source = _regroup(source, key, stop, budget)
        result = islice(source, skip, stop)
    for match in result:
        stats.returned += 1
        yield match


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
    if plan.kind == "IDHACK" or plan.repeats:
        matches = _by_keys(
            view, tree, plan, accept, rest, matcher_of, stats, budget, decode, False, None, stop
        )
        found = sum(1 for _ in islice(matches, stop))
    else:
        by_index = plan.index is not None
        matcher = _EVERY if pred is always else None if matcher_of is None else matcher_of()
        parts = _Parts(view, tree, plan, matcher, budget, stop, docs=rest is not None)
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
    stats.returned = max(found - skip, 0)
    return stats.returned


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
    after: tuple[tuple[bytes, ...], bytes] | None,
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
    return Explain(
        plan=plan.kind,
        winning_index=plan.index.name
        if plan.index
        else (ID_INDEX if plan.kind == "IDHACK" else None),
        bounds=plan.bounds,
        reverse=plan.reverse,
        sort_in_memory=bool(sort_fields) and not plan.provides_sort,
        candidates=plan.candidates,
    )
