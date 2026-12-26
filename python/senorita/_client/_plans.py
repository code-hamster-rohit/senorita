"""The plan cache (M6 design, step 4).

A query that comes again is not compiled, bounded and planned again. Its
compiled filter and bounds are kept by the filter's exact key
(``filter_key``), and its plans together with the layout of the collection
that they were made for. A plan is made again when the layout changes: an
index created, dropped or finished, the collection dropped and made again.
A new layout is a new object, and a changed filter has a new key. Whether an
index can answer ``in`` can change without that (``_texts.py``): such a query
asks each time, and there is a plan for each answer. And a plan is made again
when queries went through many entries with it (``_planner.Trial``).

Many queries differ from the one before only in their values: ``{"email": ...}``,
for another address each time. What they have in common is kept, too (``_Shape``).

The cache belongs to a cluster, because what a filter compiles to depends on
the cluster's settings. It holds the filters it has seen, values included, in
memory only.
"""

from __future__ import annotations

import datetime as _dt
import uuid
from collections.abc import Callable, Hashable, Mapping
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal

from .._config import Config
from .._core import Matcher, NotAtOnce
from .._query import Node, Predicate, compile_query, equalities, filter_key, knows_something
from .._query.operators import unwrap
from .._query.paths import split_path
from ..errors import ValidationError, types_of
from ..storage import Snapshot
from ._catalog import Layout
from ._planner import (
    FilterBounds,
    Lists,
    Plan,
    SortFields,
    Trial,
    extract_bounds,
    plan_query,
    points_range,
)
from ._texts import only_lists

if TYPE_CHECKING:
    from .transaction import Context

__all__ = ["Compiled", "Plans"]

#: Queries kept. When it is full, the cache starts again, empty: cheaper than
#: keeping an order of use, and the queries in use come back at once.
_ENTRIES = 1024
#: Only filters with at most this many characters and bytes in their fields and values.
_TEXT = 8192
#: Plans kept for one query, one for each sort, limit (``_size``) and hint it is
#: used with.
_PLANS = 16
#: A plan that usually goes through more entries than this is not for a thread that
#: must not wait (``transaction.AtOnce``).
_AT_ONCE = 1024
_NONE: Lists = frozenset()
#: Values that a filter compares a field with as they are. (``None`` is none of them:
#: an index has it for a missing field, too.)
_SINGLE = frozenset(
    {str, int, bool, bytes, float, Decimal, uuid.UUID, _dt.date, _dt.datetime},
)
#: Fields that such a filter has at most.
_FIELDS = 8


class Compiled:
    """A filter compiled for a cluster: its predicate, its bounds, its
    description for the matcher of stored records (M6 design, step 5), the
    top-level fields that the predicate reads (step 8), and the plans made
    for it so far.

    Shared between threads and calls. Nothing in it changes but the plans,
    each replaced whole with its layout, and the matcher, made once when a
    scan first needs it (two threads may both make it; either will do).
    """

    __slots__ = ("_bounds", "_elements", "_matcher", "_plans", "fields", "pred", "program")

    def __init__(
        self,
        pred: Predicate,
        bounds: FilterBounds | None,
        program: Node,
        fields: frozenset[str],
    ) -> None:
        self.pred = pred
        self._bounds = bounds
        self.program = program
        self.fields = fields
        #: The fields in which the filter looks for an element.
        self._elements = {path for path, b in (bounds or {}).items() if b.element is not None}
        self._plans: dict[Hashable, tuple[Layout, Plan]] = {}
        self._matcher: Matcher | Literal[False] | None = None  # False: none

    @property
    def bounds(self) -> FilterBounds:
        assert self._bounds is not None
        return self._bounds

    def matcher(self) -> Matcher | None:
        """The matcher of stored records for this filter, or ``None`` when it
        could answer for no record (an empty filter, unknown operators)."""
        matcher = self._matcher
        if matcher is None:
            matcher = self._matcher = (
                Matcher(self.program) if knows_something(self.program) else False
            )
        return None if matcher is False else matcher

    def plan(
        self,
        ctx: Context,
        view: Snapshot,
        layout: Layout,
        order: SortFields | None,
        hint: str | None = None,
        *,
        stop: int | None = None,
        count: bool = False,
        check: Callable[[], None] | None = None,
    ) -> Plan:
        """The plan for this filter on the collection with ``layout`` in ``view``,
        which ``ctx`` gave, with ``order`` and ``hint``. ``stop``: how many matches the
        reader takes at most (``None``: all). ``count``: they are only counted.
        ``check`` raises an error when the time of the query is over."""
        if hint is not None and not isinstance(hint, str):
            raise ValidationError(f"hint must be the name of an index, got {types_of(hint)}")
        lists = only_lists(view, layout.specs, self._elements) if self._elements else _NONE
        size = None if stop is None else stop.bit_length() // 4
        key = (None if order is None else tuple(order), hint, lists, size, count)
        kept = self._plans.get(key)
        last = None
        if kept is not None and kept[0] is layout:
            last = kept[1]
            if last.seen <= last.enough and not last.too_large:
                if last.seen > _AT_ONCE * last.runs and getattr(view, "at_once", False):
                    raise NotAtOnce  # it would begin in vain
                return last
        plain = last is None and order is None and hint is None
        if last is not None and last.too_large and last.ordered is not None:
            plan = last.ordered
        elif not plain or (known := self._known(layout, count)) is None:
            # What a transaction has written itself does not matter for the choice.
            trial = Trial(ctx._committed(view), layout.tree, self.matcher, stop, last, check)
            plan = plan_query(
                self.bounds, layout.specs, order, hint, layout.key, lists, trial=trial, count=count
            )
            if plain:
                self._learn(layout, count, plan)
        else:
            plan = known
        if len(self._plans) >= _PLANS:
            self._plans.clear()
        self._plans[key] = (layout, plan)
        return plan

    def _known(self, layout: Layout, count: bool) -> Plan | None:
        """The plan for this filter, without a sort and a hint, if one like it had it
        already."""
        return None

    def _learn(self, layout: Layout, count: bool, plan: Plan) -> None:
        """``plan`` was made for this filter, without a sort and a hint."""


Known = tuple[Layout, Plan, tuple[tuple[int, int], ...]]
"""A plan, and the layout that it was made for. Its range begins with the values of
these fields, by their number in ``_Shape.names``, each with the direction it has in the
index."""


class _Shape:
    """What filters have in common that give the same fields one value each: how they
    are compiled, and which part of which index they lead to."""

    __slots__ = ("fields", "known", "names", "paths")

    def __init__(self, names: tuple[str, ...]) -> None:
        self.names = names
        self.paths = tuple(map(split_path, names))
        self.fields = frozenset(path[0] for path in self.paths)
        #: The plan for any values, for queries and for counts.
        self.known: dict[bool, Known] = {}


class _Equalities(Compiled):
    """A filter that gives each of its fields one value."""

    __slots__ = ("_keys", "_shape", "_values")

    def __init__(self, shape: _Shape, values: list[Any], config: Config) -> None:
        pred, program, self._keys = equalities(shape.paths, values, config)
        super().__init__(pred, None, program, shape.fields)
        self._shape = shape
        self._values = values

    @property
    def bounds(self) -> FilterBounds:
        if self._bounds is None:
            spec = dict(zip(self._shape.names, self._values, strict=True))
            # A datetime without a zone that is refused did not get this far.
            self._bounds = extract_bounds(spec, "utc")
        return self._bounds

    def _known(self, layout: Layout, count: bool) -> Plan | None:
        known = self._shape.known.get(count)
        if known is None or known[0] is not layout:
            return None
        _, plan, places = known
        names, values = self._shape.names, self._values
        return Plan(
            kind=plan.kind,
            index=plan.index,
            ranges=[points_range((self._keys[i], way) for i, way in places)],
            repeats=plan.repeats,
            bounds={names[i]: {"eq": [values[i]]} for i, _ in places},
            candidates=plan.candidates,
            exact=plan.exact,
            enough=plan.enough,
        )

    def _learn(self, layout: Layout, count: bool, plan: Plan) -> None:
        index, candidates = plan.index, plan.candidates
        if index is None:
            return
        # Nobody had to look into the indexes to choose one of them, because there was
        # only one, or one that leads to a single record, or because a count takes any
        # that has just the records that match.
        if len(candidates) == 1 or candidates[0]["score"][0] or (count and plan.exact):
            names, places = self._shape.names, []
            for path, way in index.fields:
                if path not in names:
                    break
                places.append((names.index(path), way))
            self._shape.known[count] = (layout, plan, tuple(places))


def _text_in(values: tuple[Any, ...]) -> int:
    """How much text there is in a filter (``filter_key``)."""
    return sum(len(value) for value in values if isinstance(value, (str, bytes)))


class Plans:
    """A cluster's plan cache."""

    __slots__ = ("_config", "_entries", "_shapes")

    def __init__(self, config: Config) -> None:
        self._config = config
        self._entries: dict[tuple[bytes, tuple[Any, ...]], Compiled] = {}
        self._shapes: dict[tuple[bytes, tuple[str, ...]], _Shape] = {}

    def compiled(self, collection: bytes, spec: Mapping[str, Any] | None) -> Compiled:
        """``spec`` (from ``filter_spec``) compiled: kept from before, or now,
        which also validates it. ``collection`` is the catalog key of the
        collection whose plans the entry keeps."""
        key = filter_key(spec)
        if key is not None:
            kept = self._entries.get((collection, key))
            if kept is not None:
                return kept
        compiled = self._equalities(collection, spec)
        if compiled is None:
            config = self._config
            read: set[str] = set()
            pred, program = compile_query(spec, config, read)
            bounds = extract_bounds(spec, config.naive_datetime)
            compiled = Compiled(pred, bounds, program, frozenset(read))
        if key is not None and _text_in(key) <= _TEXT:
            if len(self._entries) >= _ENTRIES:
                self._entries.clear()
            self._entries[collection, key] = compiled
        return compiled

    def place(self, collection: bytes, name: str) -> Known | None:
        """Where the records are that have one value in the field ``name``, or as an
        element of the list there, if that is known: an index has them, and no others
        in that place."""
        shape = self._shapes.get((collection, (name,)))
        return None if shape is None else shape.known.get(False)

    def _equalities(self, collection: bytes, spec: Mapping[str, Any] | None) -> Compiled | None:
        """``spec`` compiled, if it gives each of its fields one value."""
        if type(spec) is not dict or not 0 < len(spec) <= _FIELDS:
            return None
        values = list(map(unwrap, spec.values()))
        if not _SINGLE.issuperset(map(type, values)):
            return None
        names = tuple(spec)
        shape = self._shapes.get((collection, names))
        if shape is None:
            if any(type(name) is not str for name in names) or sum(map(len, names)) > _TEXT:
                return None
            try:
                shape = _Shape(names)
            except ValidationError:
                return None  # there may be something wrong before that name
            if len(self._shapes) >= _ENTRIES:
                self._shapes.clear()
            self._shapes[collection, names] = shape
        return _Equalities(shape, values, self._config)

    def clear(self) -> None:
        self._entries.clear()
        self._shapes.clear()
