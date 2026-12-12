"""Query planning and execution (readme section 8.10; rule-based in M2).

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
"""

from __future__ import annotations

import heapq
import itertools
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from itertools import islice
from typing import Any

from ..codec import NaivePolicy, decode_record
from ..errors import ValidationError
from ..keys import K_LIST, K_NAN, K_POS_INF, encode_key, invert
from ..query import Literal, Predicate, compile_sort
from ..query.filter import is_operator_dict
from ..query.shape import SortKey
from ..storage import Snapshot, TreeId
from ._indexes import ID_INDEX, IndexSpec

__all__ = ["HINT_NATURAL", "Explain", "Plan", "execute", "id_keys", "plan_query"]

HINT_NATURAL = "$natural"
_MAX_POINT_COMBOS = 4096
_TOP = b"\xff"  # greater than any key byte that can follow a complete component

Match = tuple[bytes, bytes, dict[str, Any]]  # (primary key, raw record, decoded record)
SortFields = list[tuple[tuple[str, ...], int]]


# --- statistics -----------------------------------------------------------------------


@dataclass
class Explain:
    """What a query did: returned by ``Cursor.explain()``."""

    plan: str
    winning_index: str | None
    bounds: dict[str, Any]
    reverse: bool
    sort_in_memory: bool
    keys_examined: int = 0
    records_examined: int = 0
    returned: int = 0
    candidates: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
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


@dataclass
class _Bounds:
    """Index-usable conditions on one field."""

    points: dict[bytes, Any] | None = None  # encoded equality values -> display values
    lower: tuple[bytes, bool] | None = None  # (encoded bound, inclusive)
    upper: tuple[bytes, bool] | None = None
    klass: tuple[int, int] | None = None
    contradiction: bool = False
    display: dict[str, Any] = field(default_factory=dict)

    @property
    def has_range(self) -> bool:
        return self.lower is not None or self.upper is not None

    def add_points(self, values: dict[bytes, Any]) -> None:
        if self.points is None:
            self.points = dict(values)
        else:
            self.points = {k: v for k, v in self.points.items() if k in values}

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


def extract_bounds(spec: Mapping[str, Any] | None, naive: NaivePolicy) -> dict[str, _Bounds]:
    """Per-field equality points and ranges from the top level and ``$and``."""
    out: dict[str, _Bounds] = {}

    def bounds(path: str) -> _Bounds:
        return out.setdefault(path, _Bounds())

    def equal(path: str, value: Any) -> None:
        if _is_listy(value) or isinstance(value, re.Pattern):
            return  # whole-array equality and regexes cannot use index points
        bounds(path).add_points({encode_key(value, naive): value})
        bounds(path).display.setdefault("eq", []).append(value)

    def visit(node: Mapping[str, Any]) -> None:
        for name, cond in node.items():
            if name == "$and":
                for sub in cond:
                    visit(sub)
                continue
            if name.startswith("$"):
                continue  # $or / $nor: not used for bounds in M2
            if isinstance(cond, Literal):
                equal(name, cond.value)
            elif is_operator_dict(cond):
                for op, arg in cond.items():
                    value = arg.value if isinstance(arg, Literal) else arg
                    if op == "$eq":
                        equal(name, value)
                    elif op == "$in":
                        values = list(value)
                        if not any(_is_listy(v) for v in values):
                            bounds(name).add_points({encode_key(v, naive): v for v in values})
                            bounds(name).display.setdefault("in", []).extend(values)
                    elif op in ("$gt", "$gte", "$lt", "$lte"):
                        key = encode_key(value, naive)
                        if key[0] != K_LIST:
                            bounds(name).add_range(op, key)
                            bounds(name).display[op.lstrip("$")] = value
            else:
                equal(name, cond)

    if spec:
        visit(spec)
    return out


def id_keys(spec: Mapping[str, Any] | None, naive: NaivePolicy) -> list[bytes] | None:
    """Sorted primary keys when the filter pins ``_id`` to points, else ``None``."""
    found = extract_bounds(spec, naive).get("_id")
    if found is None or found.points is None:
        return None
    return sorted(k for k in found.points if not found.has_range or found.in_range(k))


# --- plans ------------------------------------------------------------------------------


@dataclass
class Plan:
    kind: str  # "IDHACK" | "IXSCAN" | "COLLSCAN"
    index: IndexSpec | None = None
    ranges: list[tuple[bytes | None, bytes | None]] = field(default_factory=lambda: [(None, None)])
    keys: list[bytes] | None = None  # IDHACK
    provides_sort: bool = False
    reverse: bool = False
    #: Records with equal sort keys already arrive in primary-key order, so no
    #: regrouping is needed (and a limited read may stop at exactly the limit).
    ties_in_pk_order: bool = False
    bounds: dict[str, Any] = field(default_factory=dict)
    candidates: list[dict[str, Any]] = field(default_factory=list)


def _component(key: bytes, direction: int) -> bytes:
    return key if direction > 0 else invert(key)


def _range_bytes(prefix: bytes, b: _Bounds, direction: int, multikey: bool) -> tuple[bytes, bytes]:
    """Byte interval of keys whose next component satisfies ``b``'s range."""
    lower, upper = b.lower, b.upper
    if multikey and lower is not None and upper is not None:
        # Different array elements may satisfy each side: keep one side only.
        upper = None
    assert b.klass is not None
    cls_lo, cls_hi = b.klass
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


def _index_plan(
    spec: IndexSpec, found: dict[str, _Bounds], sort_fields: SortFields | None
) -> tuple[tuple[Any, ...], Plan] | None:
    eq: list[tuple[str, int, list[bytes]]] = []
    range_field: tuple[str, int, _Bounds] | None = None
    combos = 1
    for path, direction in spec.fields:
        b = found.get(path)
        if b is not None and b.points is not None:
            points = sorted(
                b.points
                if spec.multikey or not b.has_range
                else [k for k in b.points if b.in_range(k)]
            )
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

    ranges: list[tuple[bytes | None, bytes | None]] = []
    point_lists = [sorted(pts) for _, _, pts in eq]
    for combo in itertools.product(*point_lists):
        prefix = b"".join(combo)
        if range_field is not None:
            _, direction, b = range_field
            ranges.append(_range_bytes(prefix, b, direction, spec.multikey))
        elif prefix:
            ranges.append((prefix, prefix + _TOP))
        else:
            ranges.append((None, None))
    if not eq and range_field is None:
        ranges = [(None, None)]  # sort only: scan the whole index

    full_point = spec.unique and len(eq) == len(spec.fields) and combos == 1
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
        ties_in_pk_order=order is not None
        and sort_fields is not None
        and _covers_index(spec, constant, sort_fields)
        and (not order or spec.unique),
        bounds=bounds,
    )


def plan_query(
    spec: Mapping[str, Any] | None,
    indexes: Iterable[IndexSpec],
    sort_fields: SortFields | None,
    naive: NaivePolicy,
    hint: str | None = None,
) -> Plan:
    """Choose a plan for a filter, an optional sort and an optional hint."""
    found = extract_bounds(spec, naive)
    ready = [s for s in indexes if s.ready]
    id_sort = sort_fields is not None and [p for p, _ in sort_fields] == [("_id",)]

    def collscan(use_bounds: bool = True) -> Plan:
        reverse = bool(id_sort and sort_fields and sort_fields[0][1] < 0)
        ranges: list[tuple[bytes | None, bytes | None]] = [(None, None)]
        bounds: dict[str, Any] = {}
        on_id = found.get("_id")
        if use_bounds and on_id is not None and on_id.points is None and on_id.has_range:
            # A range on _id scans only that slice of the primary tree.
            ranges = [] if on_id.contradiction else [_range_bytes(b"", on_id, 1, False)]
            bounds = {"_id": on_id.display}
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
            keys = id_keys(spec, naive)
            return Plan(kind="IDHACK", keys=keys) if keys is not None else collscan()
        chosen = next((s for s in ready if s.name == hint), None)
        if chosen is None:
            raise ValidationError(f"hint {hint!r} does not name an index of this collection")
        planned = _index_plan(chosen, found, sort_fields)
        if planned is not None:
            return planned[1]
        return Plan(kind="IXSCAN", index=chosen, ranges=[(None, None)])

    keys = id_keys(spec, naive)
    if keys is not None:
        return Plan(kind="IDHACK", keys=keys, bounds={"_id": found["_id"].display})

    scored: list[tuple[tuple[Any, ...], str, Plan]] = []
    for index in ready:
        planned = _index_plan(index, found, sort_fields)
        if planned is not None:
            scored.append((planned[0], index.name, planned[1]))
    candidates = [{"index": name, "score": list(score)} for score, name, _ in scored]
    if not scored:
        plan = collscan()
    else:
        best = max(scored, key=lambda item: (item[0], item[1]))
        # An index that only delivers the sort loses to the primary order for _id.
        plan = collscan() if id_sort and not best[0][1] and not best[0][2] else best[2]
    plan.candidates = candidates
    return plan


# --- execution --------------------------------------------------------------------------


def _scan_chunks(
    view: Snapshot, tree: TreeId, lo: bytes | None, hi: bytes | None, reverse: bool
) -> Iterator[tuple[bytes, bytes]]:
    """Scan in growing chunks, so a ``limit`` stops early without reading everything.

    Views with ``streaming = False`` (the btree engine until M3 step 4) are
    read in one call instead.
    """
    if not getattr(view, "streaming", True):
        yield from view.scan(tree, lo, hi, reverse=reverse)
        return
    size = 64
    while True:
        rows = list(view.scan(tree, lo, hi, reverse=reverse, limit=size))
        yield from rows
        if len(rows) < size:
            return
        if reverse:
            hi = rows[-1][0]
        else:
            lo = rows[-1][0] + b"\x00"  # the smallest key after the last one
        size = min(size * 2, 4096)


Accept = Callable[[bytes, dict[str, Any]], bool]
"""Whether a record (primary key, decoded record) belongs in the result."""


def _source(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    accept: Accept,
    stats: Explain,
    want: int | None = None,
    run_key: SortKey | None = None,
) -> Iterator[Match]:
    """Accepted records, in the plan's read order.

    ``want``: how many accepted records the caller needs (``None``: all).
    ``run_key``: the sort key, when a run of equal keys must be read whole.
    """
    if plan.kind == "IDHACK":
        keys = plan.keys or []
        get_many = getattr(view, "get_many", None)
        raws = get_many(tree, keys) if get_many else [view.get(tree, k) for k in keys]
        for pk, raw in zip(keys, raws, strict=True):
            stats.keys_examined += 1
            if raw is not None:
                stats.records_examined += 1
                doc = decode_record(raw)
                if accept(pk, doc):
                    yield pk, raw, doc
        return
    if not getattr(view, "streaming", True):
        yield from _bounded(view, tree, plan, accept, stats, want, run_key)
        return
    if plan.kind == "COLLSCAN":
        for lo, hi in plan.ranges:
            for pk, raw in _scan_chunks(view, tree, lo, hi, plan.reverse):
                stats.records_examined += 1
                doc = decode_record(raw)
                if accept(pk, doc):
                    yield pk, raw, doc
        return
    index = plan.index
    assert index is not None
    seen: set[bytes] | None = set() if index.multikey else None
    ranges = reversed(plan.ranges) if plan.reverse else plan.ranges
    for lo, hi in ranges:
        for _, pk in _scan_chunks(view, index.tree, lo, hi, plan.reverse):
            stats.keys_examined += 1
            if seen is not None:
                if pk in seen:
                    continue
                seen.add(pk)
            raw = view.get(tree, pk)
            if raw is None:
                continue  # deleted since the index entry was read
            stats.records_examined += 1
            doc = decode_record(raw)
            if accept(pk, doc):
                yield pk, raw, doc


def _read(
    view: Snapshot, tree: TreeId, plan: Plan, limit: int | None
) -> tuple[list[tuple[bytes, bytes]], int]:
    """At most ``limit`` (primary key, record) pairs in plan order, each range
    in one engine call; returns them and the index entries examined."""
    if plan.kind == "COLLSCAN":
        rows: list[tuple[bytes, bytes]] = []
        for lo, hi in plan.ranges:
            left = None if limit is None else limit - len(rows)
            rows += view.scan(tree, lo, hi, reverse=plan.reverse, limit=left)
            if limit is not None and len(rows) >= limit:
                break
        return rows, 0
    index = plan.index
    assert index is not None
    index_fetch = getattr(view, "index_fetch")  # noqa: B009  (optional capability)
    rows, examined = index_fetch(index.tree, tree, plan.ranges, plan.reverse, index.multikey, limit)
    return rows, examined


def _bounded(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    accept: Accept,
    stats: Explain,
    want: int | None,
    run_key: SortKey | None,
) -> Iterator[Match]:
    """For views with ``streaming = False``: read the result in one engine
    call with a limit and, if filtering left too few records (or cut a run of
    equal sort keys), read again with four times the limit. The worst case
    costs about twice one full read. Goes away in M3 step 4, when the btree
    engine streams from its snapshots."""
    n = None if want is None else want + (1 if run_key is not None else 0)
    while True:
        rows, examined = _read(view, tree, plan, n)
        stats.keys_examined += examined
        stats.records_examined += len(rows)
        matches: list[Match] = []
        for pk, raw in rows:
            doc = decode_record(raw)
            if accept(pk, doc):
                matches.append((pk, raw, doc))
        if n is None or want is None or len(rows) < n:
            break  # read everything there is
        if len(matches) >= want and (
            run_key is None
            or (len(matches) > want and run_key(matches[want - 1][2]) != run_key(matches[-1][2]))
        ):
            break  # enough records, and the run at the boundary is complete
        n *= 4
    yield from matches


def _seek(plan: Plan, sort_fields: SortFields | None, pk: bytes) -> Plan:
    """For pages in ``_id`` order, start the primary-tree scan right after ``pk``
    (O(log n)) instead of reading and discarding earlier records."""
    if plan.kind != "COLLSCAN" or not plan.provides_sort or not sort_fields:
        return plan
    ranges: list[tuple[bytes | None, bytes | None]] = []
    for lo, hi in plan.ranges:
        if plan.reverse:
            hi = pk if hi is None else min(hi, pk)
        else:
            start = pk + b"\x00"  # the smallest key after pk
            lo = start if lo is None else max(lo, start)
        if lo is None or hi is None or lo < hi:
            ranges.append((lo, hi))
    return replace(plan, ranges=ranges)


def _regroup(source: Iterator[Match], key: SortKey) -> Iterator[Match]:
    """Emit runs of equal sort keys in ``_id`` order, as a stable sort would."""
    run: list[Match] = []
    run_key: tuple[bytes, ...] | None = None
    for match in source:
        k = key(match[2])
        if run and k != run_key:
            yield from sorted(run, key=lambda m: m[0])
            run = []
        run_key = k
        run.append(match)
    yield from sorted(run, key=lambda m: m[0])


def execute(
    view: Snapshot,
    tree: TreeId,
    plan: Plan,
    pred: Predicate,
    sort_fields: SortFields | None,
    skip: int,
    limit: int | None,
    stats: Explain | None = None,
    after: tuple[tuple[bytes, ...], bytes] | None = None,
) -> Iterator[Match]:
    """Run ``plan``; ``limit=None`` or ``0`` means no limit.

    ``after`` (keyset pagination) keeps only records whose (sort key, primary
    key) comes after it; ``sort_fields`` must be set when it is given.
    """
    stats = stats if stats is not None else explain_of(plan)
    key = compile_sort(sort_fields) if sort_fields else None
    if after is None:

        def accept(pk: bytes, doc: dict[str, Any]) -> bool:
            return pred(doc)

    else:
        assert key is not None, "pagination needs a sort"
        plan = _seek(plan, sort_fields, after[1])

        def accept(pk: bytes, doc: dict[str, Any]) -> bool:
            return pred(doc) and (key(doc), pk) > after

    stop = skip + limit if limit else None
    in_memory_sort = key is not None and not plan.provides_sort
    regroup = (
        key is not None
        and not in_memory_sort
        and plan.kind == "IXSCAN"
        and not plan.ties_in_pk_order
    )
    source = _source(
        view,
        tree,
        plan,
        accept,
        stats,
        want=None if in_memory_sort else stop,
        run_key=key if regroup else None,
    )
    if in_memory_sort:
        assert key is not None
        sort_key = key

        def order(m: Match) -> tuple[tuple[bytes, ...], bytes]:
            # Ties broken by primary key: the result must not depend on the
            # order the plan happened to read records in.
            return sort_key(m[2]), m[0]

        ordered = (
            heapq.nsmallest(stop, source, key=order)
            if stop is not None
            else sorted(source, key=order)
        )
        result: Iterator[Match] = iter(ordered[skip:])
    else:
        if regroup:
            assert key is not None
            source = _regroup(source, key)
        result = islice(source, skip, stop)
    for match in result:
        stats.returned += 1
        yield match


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
