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

The cache belongs to a cluster, because what a filter compiles to depends on
the cluster's settings. It holds the filters it has seen, values included, in
memory only.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Mapping
from typing import TYPE_CHECKING, Any, Literal

from .._config import Config
from .._core import Matcher, NotAtOnce
from .._query import Node, Predicate, compile_query, filter_key, knows_something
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
)
from ._texts import only_lists

if TYPE_CHECKING:
    from .transaction import Context

__all__ = ["Compiled", "Plans"]

#: Queries kept. When it is full, the cache starts again, empty: cheaper than
#: keeping an order of use, and the queries in use come back at once.
_ENTRIES = 1024
#: Only filters with at most this many characters and bytes in their values.
_TEXT = 8192
#: Plans kept for one query, one for each sort, limit (``_size``) and hint it is
#: used with.
_PLANS = 16
#: A plan that usually goes through more entries than this is not for a thread that
#: must not wait (``transaction.AtOnce``).
_AT_ONCE = 1024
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
        bounds: FilterBounds,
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
        if last is not None and last.too_large and last.ordered is not None:
            plan = last.ordered
        else:
            # What a transaction has written itself does not matter for the choice.
            trial = Trial(ctx._committed(view), layout.tree, self.matcher, stop, last, check)
            plan = plan_query(
                self.bounds, layout.specs, order, hint, layout.key, lists, trial=trial, count=count
            )
        if len(self._plans) >= _PLANS:
            self._plans.clear()
        self._plans[key] = (layout, plan)
        return plan


def _text_in(values: tuple[Any, ...]) -> int:
    """How much text there is in the values of a filter (``filter_key``)."""
    return sum(len(value) for value in values if isinstance(value, (str, bytes)))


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
        if key is not None and _text_in(key) <= _TEXT:
            if len(self._entries) >= _ENTRIES:
                self._entries.clear()
            self._entries[collection, key] = compiled
        return compiled

    def clear(self) -> None:
        self._entries.clear()
