"""The plan cache (M6 design, step 4).

A query that comes again is not compiled, bounded and planned again. Its
compiled filter and bounds are kept by the filter's exact key
(``filter_key``), and its plans together with the layout of the collection
that they were made for. A plan is made again when the layout changes: an
index created, dropped or finished, the collection dropped and made again.
A new layout is a new object, and a changed filter has a new key. Whether an
index can answer ``in`` can change without that (``_texts.py``): such a query
asks each time, and there is a plan for each answer.

The cache belongs to a cluster, because what a filter compiles to depends on
the cluster's settings. It holds the filters it has seen, values included, in
memory only.
"""

from __future__ import annotations

from collections.abc import Hashable, Mapping
from typing import Any, Literal

from .._config import Config
from .._core import Matcher
from .._query import Node, Predicate, compile_query, filter_key, knows_something
from ..errors import ValidationError, types_of
from ..storage import Snapshot
from ._catalog import Layout
from ._planner import Bounds, Lists, Plan, SortFields, extract_bounds, plan_query
from ._texts import only_lists

__all__ = ["Compiled", "Plans"]

#: Queries kept. When it is full, the cache starts again, empty: cheaper than
#: keeping an order of use, and the queries in use come back at once.
_ENTRIES = 1024
#: Plans kept for one query, one for each sort and hint it is used with.
_PLANS = 8
_NONE: Lists = frozenset()


class Compiled:
    """A filter compiled for a cluster: its predicate, its bounds, its
    description for the matcher of stored records (M6 design, step 5), the
    top-level fields that the predicate reads (step 8), and the plans made
    for it so far.

    Shared between threads and calls. Nothing in it changes but the plans,
    each replaced whole with its layout, and the matcher, made once when a
    scan first needs it (two threads may both make it; either will do).
    """

    __slots__ = ("_elements", "_matcher", "_plans", "bounds", "fields", "pred", "program")

    def __init__(
        self,
        pred: Predicate,
        bounds: dict[str, Bounds],
        program: Node,
        fields: frozenset[str],
    ) -> None:
        self.pred = pred
        self.bounds = bounds
        self.program = program
        self.fields = fields
        #: The fields in which the filter looks for an element.
        self._elements = {path for path, b in bounds.items() if b.element is not None}
        self._plans: dict[Hashable, tuple[Layout, Plan]] = {}
        self._matcher: Matcher | Literal[False] | None = None  # False: none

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
        self, view: Snapshot, layout: Layout, order: SortFields | None, hint: str | None = None
    ) -> Plan:
        """The plan for this filter on the collection with ``layout`` in
        ``view``, with ``order`` and ``hint``."""
        if hint is not None and not isinstance(hint, str):
            raise ValidationError(f"hint must be the name of an index, got {types_of(hint)}")
        lists = only_lists(view, layout.specs, self._elements) if self._elements else _NONE
        key = (None if order is None else tuple(order), hint, lists)
        kept = self._plans.get(key)
        if kept is not None and kept[0] is layout:
            return kept[1]
        plan = plan_query(self.bounds, layout.specs, order, hint, layout.key, lists)
        if len(self._plans) >= _PLANS:
            self._plans.clear()
        self._plans[key] = (layout, plan)
        return plan


class Plans:
    """A cluster's plan cache."""

    __slots__ = ("_config", "_entries")

    def __init__(self, config: Config) -> None:
        self._config = config
        self._entries: dict[tuple[bytes, tuple[Any, ...]], Compiled] = {}

    def compiled(self, collection: bytes, spec: Mapping[str, Any] | None) -> Compiled:
        """``spec`` (from ``filter_spec``) compiled: kept from before, or now,
        which also validates it. ``collection`` is the catalog key of the
        collection whose plans the entry keeps."""
        key = filter_key(spec)
        if key is not None:
            kept = self._entries.get((collection, key))
            if kept is not None:
                return kept
        config = self._config
        read: set[str] = set()
        pred, program = compile_query(spec, config, read)
        bounds = extract_bounds(spec, config.naive_datetime)
        compiled = Compiled(pred, bounds, program, frozenset(read))
        if key is not None:
            if len(self._entries) >= _ENTRIES:
                self._entries.clear()
            self._entries[collection, key] = compiled
        return compiled

    def clear(self) -> None:
        self._entries.clear()
