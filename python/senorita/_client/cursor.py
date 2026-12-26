"""Lazy query cursors."""

from __future__ import annotations

import contextlib
import copy
import itertools
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from time import monotonic
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from .._codec import decode_record
from .._core import Grouper, NotAtOnce
from .._query import (
    Predicate,
    always,
    compile_sort,
    compiled_projection,
    filter_spec,
    normalize_sort,
)
from .._query.limits import MOST_RECORDS, Budget
from .._query.shape import Projection
from ..errors import InvalidOperation, TransactionExpired, ValidationError, shown, types_of
from . import _paging
from ._indexes import IndexSpec
from ._planner import (
    Explain,
    Match,
    Plan,
    Range,
    Rest,
    Shape,
    SortFields,
    count_matches,
    decoding,
    execute,
    explain_of,
    give_matches,
    in_order,
    list_decoder,
    sorted_lists,
    sorts_stored,
    whole_lists,
)

if TYPE_CHECKING:
    from ._maintenance import Lease
    from .collection import Collection, Filter

__all__ = ["Cursor"]

#: What a loop over a selection reads ahead (``Cursor._each``): so many records,
#: or as many as have so many bytes. The first groups are smaller.
_AHEAD = 64
_AHEAD_BYTES = 1 << 20
#: Records in the first list that the engine decodes: for a loop, which may end soon,
#: and for ``to_list()``. The next ones are longer.
_FEW, _LIST, _MOST = 4, 64, 1024


def _count_arg(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValidationError(f"{name} must be a non-negative int, got {types_of(value)}")
    return min(value, MOST_RECORDS)


def _positive_arg(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValidationError(f"{name} must be a positive int, got {types_of(value)}")
    return min(value, MOST_RECORDS)


def close_generator(gen: Generator[Any] | None) -> None:
    """Run a suspended generator's cleanup now, in this thread: a cursor's
    releases its snapshot. Dropping the generator would leave that to when it
    is freed, which can come later: on the free-threaded build, freeing an
    object that another thread created may wait for that thread (the async
    API's cursors run in pool threads and close on the event loop). A
    generator running in another thread is left to end there."""
    if gen is not None:
        with contextlib.suppress(ValueError):  # "generator already executing"
            gen.close()


class Results:
    """What the cursors share: records from a generator, read once, whose
    looking for the next one is limited in time (``budget``).

    Code in this library that loops over a cursor takes the generator from
    ``_resume()``. Only a reader outside it goes through ``__next__``, where
    the time it keeps a record does not count.
    """

    def __init__(self, collection: Collection, budget: Budget, running: bool = False) -> None:
        """``running``: the clock of ``budget`` runs already, for a bigger
        operation that this one is a part of."""
        self._collection = collection
        self._cluster = collection.database.cluster
        self._budget = budget
        self._part = running
        self._iter: Generator[dict[str, Any]] | None = None
        self._closed = False
        self._paused = 0.0  # when the reader got the last record
        self._waiting = False  # the reader has it, and the clock stands still
        #: Entries read from the engine at a time (None: 64, doubling up to 4,096).
        self._batch: int | None = None

    #: The operation that the metrics count it as.
    _kind = "find"

    def _execute(self) -> Generator[dict[str, Any]]:
        raise NotImplementedError

    def _details(self) -> dict[str, Any]:
        """What the log of slow operations shows besides the plan."""
        raise NotImplementedError

    def _finished(self, error: Exception | None) -> None:
        """The generator ended, or was closed: measure the whole operation."""
        if self._part:
            return
        end = self._paused if self._waiting else monotonic()
        took = int((end - self._budget.began) * 1e9)
        self._cluster._metrics.finish(
            self._kind, took, error, self._collection, self._budget, self._details()
        )

    def _on(self, collection: Collection) -> Self:
        """The same query, which has not begun, on another handle of the collection."""
        twin = object.__new__(type(self))
        twin.__dict__.update(self.__dict__)
        twin._move_to(collection)
        return twin

    def _move_to(self, collection: Collection) -> None:
        self._collection = collection

    def _resume(self) -> Iterator[dict[str, Any]]:
        """The generator. The clock starts, or goes on from ``_pause()``."""
        if self._closed:
            return iter(())
        if self._iter is None:
            if not self._part:
                self._budget.start()
            self._iter = self._execute()
        elif not self._part:
            self._go_on()
        return self._iter

    def _go_on(self) -> None:
        pause = monotonic() - self._paused
        self._budget.deadline += pause
        self._budget.began += pause
        self._waiting = False

    def _pause(self) -> None:
        self._paused = monotonic()
        self._waiting = True

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> dict[str, Any]:
        if self._closed:
            raise StopIteration
        self._cluster._check_open()
        records = self._iter
        if records is None:
            record = next(self._resume())
        else:
            # As _go_on() does, without another call for every record.
            budget = self._budget
            pause = monotonic() - self._paused
            budget.deadline += pause
            budget.began += pause
            self._waiting = False
            record = next(records)
        self._waiting = True
        self._paused = monotonic()
        return record

    def batch_size(self, count: int) -> Self:
        """Records read from the engine at a time: by default 64, doubling up
        to 4,096. Set it before the first record is read."""
        if self._iter is not None or self._closed:
            raise InvalidOperation("cannot change a cursor after iteration has started")
        self._batch = _positive_arg("batch_size", count)
        return self

    def to_list(self, length: int | None = None) -> list[dict[str, Any]]:
        """The records not read yet. With ``length``, at most that many, and
        the cursor stays open for the rest."""
        self._cluster._check_open()
        if length is None:
            return self._all()
        return self._some(_positive_arg("length", length))

    def _all(self) -> list[dict[str, Any]]:
        """The records not read yet."""
        return list(self._resume())

    def _some(self, count: int) -> list[dict[str, Any]]:
        """The next ``count`` records."""
        records = list(itertools.islice(self._resume(), count))
        if not self._part and self._iter is not None:
            self._pause()  # the caller has them: the clock stands still
        return records

    def close(self) -> None:
        """Stop iterating and release the cursor's snapshot, at once."""
        self._closed = True
        gen, self._iter = self._iter, None
        close_generator(gen)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


class Cursor(Results):
    """The records that match, one after another: ``for record in cursor``.

    The query is checked when the cursor is created, and runs when the first
    record is asked for. Until then, ``sort``, ``skip``, ``limit``, ``hint`` and
    ``after`` can be chained. ``query_timeout`` limits the time that it spends
    looking for records; the time between them does not count.

    To go through pages, pass the ``last_token`` of one to
    ``find(..., after=token)`` for the next, with the same filter and sort.
    """

    def __init__(
        self,
        collection: Collection,
        filter: Filter,
        projection: Mapping[str, Any] | Sequence[str] | None = None,
        *,
        sort: Any = None,
        skip: int = 0,
        limit: int = 0,
        hint: str | None = None,
        after: str | None = None,
        budget: Budget,
        running: bool = False,
        shape: Shape = "dict",
        reads: frozenset[str] | None = None,
    ) -> None:
        """``shape``: what the reader gets for each record. ``reads``: the only
        fields that the reader looks at, in place of a ``projection``."""
        super().__init__(collection, budget, running)
        self._shape = shape
        self._reads = reads
        # Both come from the filter as it is now: a dict that the caller
        # changes before the query runs must not change half of the query.
        spec = None if filter is None else filter_spec(filter)
        self._filter = spec
        self._query = collection._compiled(spec)
        # For the collection's key as far as it is known: ``_plan`` asks.
        self._key, self._projected = collection._projection(projection)
        self._projection = None if projection is None else copy.copy(projection)
        self._hint = hint
        self._after = after
        #: The last record returned: its key in the tree, and as it is stored.
        self._last: Match | None = None
        #: Whether the generator gives lists of records (``_in_lists()``), and how many
        #: the first one has.
        self._lists = False
        self._first = _FEW
        #: What ``__next__`` has left of such a list.
        self._rows: Iterator[dict[str, Any]] | None = None
        #: How long its snapshot stays open (``None``: not begun, or as long as
        #: the transaction).
        self._lease: Lease | None = None
        self._sort: SortFields | None = None
        self._skip = _count_arg("skip", skip)
        self._limit = _count_arg("limit", limit)
        if sort is not None:
            self._sort = normalize_sort(sort)

    @property
    def _last_size(self) -> int:
        """Size of the last record returned, as it is stored."""
        return 0 if self._last is None else len(self._last[1])

    def _check_not_started(self) -> None:
        if self._iter is not None or self._closed:
            raise InvalidOperation("cannot change a cursor after iteration has started")

    def sort(self, key_or_list: Any, direction: int | None = None) -> Self:
        """Set the order: ``"price"``, or ``"-price"`` for the highest first. The same as
        ``("price", DESC)`` or ``-F.price``. Or a list of them, where the later ones
        decide if the earlier ones are equal. Records with equal values come in the
        order of their key, the ``_id``."""
        self._check_not_started()
        self._sort = normalize_sort(key_or_list, direction)
        return self

    def skip(self, count: int) -> Self:
        """Leave out the first ``count`` records. They are read all the same, so
        for paging :meth:`after` is faster."""
        self._check_not_started()
        self._skip = _count_arg("skip", count)
        return self

    def limit(self, count: int) -> Self:
        """Return at most ``count`` records; 0 means no limit."""
        self._check_not_started()
        self._limit = _count_arg("limit", count)
        return self

    def hint(self, index: str) -> Self:
        """Force a plan: an index name, ``"_id_"`` or ``"$natural"`` (full scan)."""
        self._check_not_started()
        self._hint = index
        return self

    def after(self, token: str) -> Self:
        """Continue after the position a previous page's ``last_token`` marks.

        Use the same filter and sort as that page. Without a sort, pages go in
        ``_id`` order.
        """
        self._check_not_started()
        self._after = token
        return self

    @property
    def last_token(self) -> str | None:
        """Token for the next page: the position of the last record returned.

        ``None`` until a record has been returned. Needs a defined order: a
        ``sort``, or a cursor created with ``after``.
        """
        return self._token_for(self._last)

    def _token_for(self, last: Match | None) -> str | None:
        """The pagination token for the page after ``last`` (``None``: nothing
        returned yet)."""
        order = self._order()
        if order is None:
            raise InvalidOperation(
                f"pagination needs a defined order: pass sort=..., e.g. {shown(self._key)}"
            )
        if last is None:
            return None
        # As it is stored: the reader may have changed the dict.
        pk, raw, _ = last
        return _paging.make_token(order, (compile_sort(order)(decode_record(raw)), pk))

    def _order(self) -> SortFields | None:
        """The effective sort: pages without an explicit sort go in the order of
        the key (``_id``)."""
        if self._sort is not None:
            return self._sort
        if self._after is not None:
            return [((self._key,), 1)]
        return None

    def _position(self) -> _paging.Position | None:
        if self._after is None:
            return None
        return _paging.read_token(self._after, self._order())

    def explain(self) -> Explain:
        """Run the query, and report the plan and the work it did. The cursor
        itself stays as it is, and so does its time limit."""
        # The report is the caller's own: plans are shared (the plan cache).
        budget = Budget(self._budget.timeout, self._budget.memory)
        budget.start()
        with self._collection._ctx._read() as snapshot:
            planned = self._plan(snapshot, budget)
            if planned is None:
                return Explain("EOF", None, {}, False, False)  # the collection does not exist
            plan, tree, alive, _ = planned
            order = self._order()
            stats = explain_of(plan, order)
            for _ in execute(
                snapshot,
                tree,
                plan,
                self._query.pred,
                order,
                self._skip,
                self._limit,
                budget,
                stats,
                self._position(),
                alive=alive,
                matcher_of=self._query.matcher,
            ):
                pass
            return copy.deepcopy(stats)

    def _plan(
        self, snapshot: Any, budget: Budget, count: bool = False
    ) -> tuple[Plan, int, Predicate | None, Sequence[IndexSpec]] | None:
        """The plan, the tree, what keeps expired records out (``None``: none
        can expire) and the indexes that make them expire; ``None`` if the
        collection does not exist. ``count``: the records are only counted."""
        layout = self._collection._layout(snapshot)
        if layout is None:
            return None
        if layout.key != self._key:
            self._key = layout.key
            self._projected = compiled_projection(self._projection, layout.key)
        plan = self._query.plan(
            self._collection._ctx,
            snapshot,
            layout,
            self._order(),
            self._hint,
            stop=self._skip + self._limit if self._limit else None,
            count=count and not layout.expiring,
            check=budget.check,
        )
        alive = self._collection._alive(layout.expiring) if layout.expiring else None
        return plan, layout.tree, alive, layout.expiring

    def _count(self) -> int:
        """How many records the query finds (``Collection.count``, whose clock
        runs already)."""
        with self._collection._ctx._read() as snapshot:
            planned = self._plan(snapshot, self._budget, count=True)
            if planned is None:
                return 0
            plan, tree, alive, expiring = planned
            # Of a record that is decoded, only what the filter reads.
            nothing = Projection(dict, frozenset(), True, True)
            decode, _ = decoding(nothing, self._query.fields, None, expiring)
            return count_matches(
                snapshot,
                tree,
                plan,
                self._query.pred,
                self._skip,
                self._limit,
                self._budget,
                alive=alive,
                matcher_of=self._query.matcher,
                decode=decode,
            )

    def _given(self, grouper: Grouper) -> bool:
        """Give every record that the query finds to ``grouper``, in the order of the
        cursor, which stays as it is. ``False``: it has not taken all of them, or
        this query needs Python."""
        if self._closed:
            return grouper.finish()
        if self._skip or self._limit:
            return False
        with self._collection._ctx._read() as snapshot:
            planned = self._plan(snapshot, self._budget)
            if planned is None:
                return grouper.finish()
            plan, tree, alive, expiring = planned
            if self._order() is not None and not (
                plan.provides_sort and (plan.kind != "IXSCAN" or plan.ties_in_pk_order)
            ):
                return False
            nothing = Projection(dict, frozenset(), True, True)
            decode, _ = decoding(nothing, self._query.fields, None, expiring)
            return give_matches(
                snapshot,
                tree,
                plan,
                self._query.pred,
                grouper,
                self._budget,
                alive=alive,
                matcher_of=self._query.matcher,
                decode=decode,
            )

    def _each(self) -> Generator[dict[str, Any]]:
        """The records, for a reader who loops over them and has no other use for
        the cursor. They are read ahead in small groups. So the clock is looked
        at twice for each group, and not for each record as in ``__next__``.
        Apart from that there is no difference: an error comes after the records
        before it, and an expired cursor fails at once."""
        self._cluster._check_open()
        budget = self._budget
        try:
            for group in self._in_lists(_FEW):
                paused = self._paused = monotonic()
                self._waiting = True
                lease = self._lease
                if lease is None:  # in a transaction, which has its own limit
                    yield from group
                else:
                    for record in group:
                        yield record
                        if lease.expired is not None:
                            raise self._over(lease)
                        lease.read = True
                # As _go_on() does.
                pause = monotonic() - paused
                budget.deadline += pause
                budget.began += pause
                self._waiting = False
            self._iter, self._closed = None, True
        finally:
            if not self._closed:
                self.close()

    def _in_lists(self, first: int) -> Iterator[list[Any]]:
        """``_resume()`` for somebody who has a use for many records at once: they come
        in lists. The first one has up to ``first`` records, and the next ones have more."""
        if self._iter is None:
            self._lists, self._first = True, first
        assert self._lists
        return self._resume()  # type: ignore[return-value]

    def _flow(self) -> Iterator[dict[str, Any]]:
        """The records one after the other, for a reader who takes them all or stops for
        good: ``_in_lists()`` as one stream."""
        return itertools.chain.from_iterable(self._in_lists(_FEW))

    def _by_record(self) -> bool:
        """Whether the records have to come one after the other: if they have an order,
        the reader can ask for ``last_token`` after each one."""
        return self._order() is not None

    def __next__(self) -> dict[str, Any]:
        rows = self._rows
        if rows is not None:
            for record in rows:
                lease = self._lease
                if lease is None:
                    self._cluster._check_open()
                elif lease.expired is not None:
                    raise self._over(lease)
                else:
                    lease.read = True
                return record
        elif self._closed or self._by_record():
            return super().__next__()
        self._cluster._check_open()
        self._rows = rows = iter(next(self._in_lists(_FEW)))
        self._pause()
        return next(rows)

    def _all(self) -> list[dict[str, Any]]:
        if self._iter is not None and not self._lists:
            return super()._all()
        records = list(self._rows or ())
        for some in self._in_lists(_LIST):
            records += some
        return records

    def _some(self, count: int) -> list[dict[str, Any]]:
        if self._by_record():
            return super()._some(count)
        if self._iter is None:
            self._rows = iter(next(self._in_lists(min(count, _MOST)), ()))
            self._pause()
        return list(itertools.islice(self, count))

    def close(self) -> None:
        self._rows = None
        super().close()

    def _over(self, lease: Lease) -> TransactionExpired:
        """The error for a cursor whose snapshot is gone."""
        self._cluster._check_open()
        return TransactionExpired(lease.expired or "")

    def _as_lists(
        self,
        view: Any,
        tree: int,
        plan: Plan,
        projected: Projection | None,
        position: _paging.Position | None,
        stats: Explain,
    ) -> Generator[tuple[list[Any], Match], None, Rest | None] | None:
        """The records in lists that the engine decodes, or ``None`` if it needs help: to
        put them in order, or to tell whether they match, or for what is wanted of each."""
        order, query = self._order(), self._query
        whole = position is None and in_order(plan, order)
        if not whole and not sorts_stored(plan, order):
            return None
        decoder, matcher = list_decoder(projected, self._shape), query.matcher()
        if decoder is None or (matcher is None and query.pred is not always):
            return None
        size, grow = self._batch or self._first, self._batch is None
        if whole:
            return whole_lists(
                *(view, tree, plan, self._skip, self._limit, self._budget, stats),
                *(matcher, decoder, size, grow),
            )
        assert order is not None
        decode, _ = decoding(projected, query.fields, order, (), self._shape)
        return sorted_lists(
            *(view, tree, plan, query.pred, order, self._skip, self._limit, position),
            *(self._budget, stats, matcher, decode, decoder, size, grow),
        )

    def _whole(
        self, lists: Generator[tuple[list[Any], Match], None, Rest | None]
    ) -> Generator[Any, None, Rest | None]:
        """The records of ``lists``, and what it returns."""
        lease = self._lease
        try:
            while True:
                records, self._last = next(lists)
                yield records
                if lease is not None:  # as in ``_run()``
                    if lease.expired is not None:
                        raise self._over(lease)
                    lease.read = True
        except StopIteration as end:
            left: Rest | None = end.value
            return left

    def _groups(self, found: Iterator[Match], finish: Callable[[Any], Any] | None) -> Iterator[Any]:
        """The records in lists of 1, 2, 4 and so on: a reader who stops early has
        not paid for many more than it took."""
        group: list[Any] = []
        most, size = 1, 0
        try:
            for match in found:
                self._last = match
                group.append(match[2] if finish is None else finish(match[2]))
                size += len(match[1])
                if len(group) >= most or size >= _AHEAD_BYTES:
                    full, group, size = group, [], 0
                    most = min(2 * most, _AHEAD)
                    yield full
        except NotAtOnce:
            raise  # a thread begins again, also with these
        except Exception:
            if group:
                yield group  # those that came before the error
            raise
        if group:
            yield group

    def _details(self) -> dict[str, Any]:
        order = self._order()
        sort = None if order is None else {".".join(parts): way for parts, way in order}
        return {"filter": self._filter, "sort": sort}

    def _execute(self) -> Generator[dict[str, Any]]:
        error = None
        try:
            yield from self._run()
        except Exception as exc:
            error = exc
            raise
        finally:
            self._finished(error)

    def _run(self) -> Generator[dict[str, Any]]:
        # The snapshot is released when the iteration ends, the cursor is
        # closed, or the generator is garbage-collected.
        ctx = self._collection._ctx
        with ctx._read() as snapshot:
            # It expires once the cursor goes unread for cursor_idle_timeout
            # (inside a transaction, the transaction's own limit applies).
            cluster = self._collection.database.cluster
            lease = None if ctx._in_transaction else cluster._cursor_lease(snapshot)
            self._lease = lease
            planned = self._plan(snapshot, self._budget)
            # The plan has found out the key, by which records without a sort are sorted.
            position = self._position()
            if planned is None:
                return
            plan, tree, alive, expiring = planned
            order = self._order()
            projected = self._projected
            if self._reads is not None:
                projected = Projection(dict, self._reads, True, True)
            stats = explain_of(plan, order)
            if self._budget.stats is None:
                self._budget.stats = stats
            ranges: list[Range] | None = None
            skip = self._skip
            limit: int | None = self._limit
            if self._lists and alive is None:
                lists = self._as_lists(snapshot, tree, plan, projected, position, stats)
                if lists is not None:
                    left = yield from self._whole(lists)
                    if left is None:
                        return
                    ranges, skip, limit = left
            decode, finish = decoding(projected, self._query.fields, order, expiring, self._shape)
            if self._reads is not None:
                finish = None  # it does not mind what else there is
            found = execute(
                snapshot,
                tree,
                plan,
                self._query.pred,
                order,
                skip,
                limit,
                self._budget,
                stats,
                position,
                alive=alive,
                matcher_of=self._query.matcher,
                decode=decode,
                batch=self._batch,
                ranges=ranges,
            )
            if self._lists:
                yield from self._groups(found, finish)
                return
            for match in found:
                self._last = match
                yield match[2] if finish is None else finish(match[2])
                if lease is not None:
                    # Read again. An expired cursor fails at once, even when
                    # it already holds the records that come next.
                    if lease.expired is not None:
                        raise self._over(lease)
                    lease.read = True

    def __repr__(self) -> str:
        return f"<Cursor on {self._collection.full_name}>"
