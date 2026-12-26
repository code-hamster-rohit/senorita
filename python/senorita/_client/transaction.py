"""Transactions: snapshot isolation with optimistic concurrency (plan 8.6).

Every operation runs in a *context*:

* ``AutoCommit``, the cluster's own: each operation is a transaction of its
  own. It reads a fresh snapshot, builds a batch and commits it at once with
  the snapshot's timestamp. After a ``WriteConflict`` it simply runs again on a
  newer snapshot, so single operations never surface conflicts (see ``_Gate``).
* ``Transaction``, an explicit one: operations read the transaction's snapshot
  overlaid with its own earlier writes, and stage their batches in a private
  write set. Commit applies everything atomically; if another transaction
  committed a conflicting write first, it raises ``WriteConflict`` and applies
  nothing (first committer wins).

Operations are written once, as ``op(view, batch) -> result``: read through
``view``, add writes to ``batch``, return a result. ``context._write(op)`` runs
one. It may run it several times, on newer snapshots, so an operation must
have no effect besides the batch it builds.

Snapshot isolation allows *write skew*: two transactions that each read what
the other writes can both commit. ``serializable`` isolation comes later.
"""

from __future__ import annotations

import datetime as _dt
import math
import random
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, replace
from functools import partial
from itertools import batched, islice, repeat
from types import TracebackType
from typing import TYPE_CHECKING, Protocol, Self, TypeVar

from .._core import NotAtOnce
from .._names import validate_database_name
from ..errors import InvalidOperation, TransactionExpired, TransactionTooLarge, WriteConflict
from ..storage import (
    Check,
    CreateTree,
    Delete,
    Documents,
    DropTree,
    Selected,
    Snapshot,
    TreeId,
    WriteBatch,
    documents_from_select,
    select_from_chunk,
)
from ..storage._pmap import SortedMap
from . import _catalog

if TYPE_CHECKING:
    from .._core import Decoder, Grouper, Matcher, Sorter
    from .cluster import Cluster
    from .collection import Collection
    from .database import Database

__all__ = ["AtOnce", "AutoCommit", "Context", "Transaction"]

T = TypeVar("T")
Operation = Callable[[Snapshot, WriteBatch], T]

#: Optimistic attempts of a single operation, or of a function in a transaction,
#: before it runs alone.
OPTIMISTIC_ATTEMPTS = 4
#: A function runs alone for this many seconds at most: it is the user's, and may
#: wait for something that needs the gate.
FUNCTION_ALONE = 5.0
_BACKOFF_BASE = 0.0005  # seconds; doubles with every attempt
_BACKOFF_CAP = 0.05
#: Entries that are read or counted together where a transaction has written.
_PART = 1024


def _backoff_delay(attempt: int) -> float:
    """A random wait that grows with ``attempt`` (full jitter), so
    transactions that conflicted do not collide again in lockstep."""
    # The exponent stops growing long before the cap is reached: 2**attempt
    # would overflow a float after about a thousand attempts.
    limit = min(_BACKOFF_CAP, _BACKOFF_BASE * 2 ** min(attempt, 16))
    return random.uniform(0, limit)


def _backoff(attempt: int) -> None:
    """Sleep for :func:`_backoff_delay`."""
    time.sleep(_backoff_delay(attempt))


def _expired_message(limit: float) -> str:
    """The error of a transaction that stayed open longer than ``max_txn_duration``."""
    return (
        f"the transaction was open longer than max_txn_duration ({limit:g}s) and was "
        "rolled back; keep transactions short, or raise the limit"
    )


def _too_large(limit: int) -> Exception:
    return TransactionTooLarge(
        f"the transaction would stage more than max_write_set ({limit} bytes) of "
        "writes; commit in smaller transactions, or raise the limit"
    )


class Context(Protocol):
    """Where a database or collection handle reads and writes."""

    @property
    def _in_transaction(self) -> bool: ...

    def _now(self) -> _dt.datetime:
        """The time by which records expire."""
        ...

    def _read(self) -> Snapshot:
        """A view to read from; use it in a ``with`` block."""
        ...

    def _look(self) -> Snapshot:
        """``_read()`` for a moment, to find one record: it may be in no list of the
        snapshots that are open."""
        ...

    def _write(self, op: Operation[T]) -> T:
        """Run ``op`` (see the module docstring) and return its result."""
        ...

    def _committed(self, view: Snapshot) -> Snapshot:
        """What ``view``, given to an operation, shows of what is committed."""
        ...


class _Alone:
    """The one that runs alone, until this time at most (of ``time.monotonic()``)."""

    __slots__ = ("until",)

    def __init__(self, seconds: float) -> None:
        self.until = time.monotonic() + seconds


class _Held(threading.local):
    """How often each thread holds a gate."""

    depth = 0


class _Gate:
    """Keeps operations from starving under contention.

    Operations run optimistically, many at once (*shared*). One that keeps
    conflicting runs *alone*: new operations, and the commits of explicit
    transactions, wait until it is done, so its next attempt cannot conflict.
    Contended hot spots are serialised; nothing else is. A thread that already
    holds the gate passes through, so nested use cannot deadlock.

    Those that had to wait for one that ran alone go before the next of that
    kind, so a hot spot does not keep everybody else out either.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._shared = 0
        self._alone: _Alone | None = None
        self._waiting = 0  # threads waiting to run alone
        self._queue = 0  # threads waiting to run with others
        self._first = 0  # how many of these go before the next that runs alone
        self._held = _Held()

    def _wait_while(self, busy: Callable[[], object]) -> None:
        """Wait, with the lock, until ``busy()`` is false."""
        while busy():
            alone = self._alone
            left = math.inf if alone is None else alone.until - time.monotonic()
            if left > 0:
                self._cond.wait(None if left == math.inf else left)
            else:  # it takes too long, and may be waiting for one of us
                self._over()

    def _over(self) -> None:
        self._alone = None
        self._first = self._queue
        self._cond.notify_all()

    def enter_shared(self) -> None:
        held = self._held
        if held.depth:
            held.depth += 1
            return
        with self._lock:
            if self._alone is not None or self._waiting:
                self._queue += 1
                try:
                    self._wait_while(
                        lambda: self._alone is not None or (self._waiting and not self._first)
                    )
                finally:  # also if it is interrupted
                    self._queue -= 1
                    if self._first:
                        self._first -= 1
                        self._cond.notify_all()
            self._shared += 1
        held.depth = 1

    def exit_shared(self) -> None:
        held = self._held
        held.depth -= 1
        if held.depth:
            return
        with self._lock:
            self._shared -= 1
            if self._waiting and not self._shared:
                self._cond.notify_all()

    def enter_exclusive(self, seconds: float = math.inf) -> _Alone | None:
        """Wait until no one else holds the gate, then hold it alone, for this
        many ``seconds`` at most. Returns what ``exit_exclusive()`` needs, or
        ``None`` (and holds nothing more) if this thread already holds it:
        waiting for itself would deadlock."""
        if self._held.depth:
            return None
        with self._cond:
            self._waiting += 1
            try:
                self._wait_while(lambda: self._alone is not None or self._shared or self._first)
            finally:
                self._waiting -= 1
                if not self._waiting:
                    self._cond.notify_all()  # if interrupted, let shared waiters in
            self._alone = alone = _Alone(seconds)
        self._held.depth = 1
        return alone

    def exit_exclusive(self, alone: _Alone) -> None:
        self._held.depth = 0
        with self._cond:
            if self._alone is alone:  # it did not take too long
                self._over()


class AutoCommit:
    """The cluster's context: each operation is a transaction of its own."""

    __slots__ = ("_cluster",)
    _in_transaction = False

    def __init__(self, cluster: Cluster) -> None:
        self._cluster = cluster

    def _now(self) -> _dt.datetime:
        return _dt.datetime.now(_dt.UTC)

    def _read(self) -> Snapshot:
        return self._cluster._snapshot()

    def _look(self) -> Snapshot:
        self._cluster._check_open()
        return self._cluster._engine.snapshot()

    def _committed(self, view: Snapshot) -> Snapshot:
        return view

    def _write(self, op: Operation[T], sync: bool | None = None) -> T:
        """``sync``: whether to wait until it is on the disk (``None``: as the
        cluster's ``durability`` says)."""
        gate = self._cluster._gate
        for attempt in range(OPTIMISTIC_ATTEMPTS):
            if attempt:
                _backoff(attempt)
            gate.enter_shared()
            try:
                return self._attempt(op, sync)
            except WriteConflict:
                pass
            finally:
                gate.exit_shared()
        # Still conflicting: run alone. Every other operation, and every
        # explicit commit, waits at the gate, so this attempt cannot conflict.
        alone = gate.enter_exclusive()
        if alone is None:
            return self._attempt(op, sync)  # nested in this thread's own operation
        try:
            while True:
                try:
                    return self._attempt(op, sync)
                except WriteConflict:  # with a function that ran alone for too long
                    pass
        finally:
            gate.exit_exclusive(alone)

    def _attempt(self, op: Operation[T], sync: bool | None) -> T:
        with self._cluster._snapshot() as view:
            batch = WriteBatch(self._cluster._engine.max_batch_bytes)
            result = op(view, batch)
            if batch.writes:
                self._cluster._commit(batch, view.ts, sync)
            return result


class AtOnce(AutoCommit):
    """The cluster's context for the thread of an event loop, which must not wait. It
    only reads. Where a read would have to wait, or takes longer than a moment, it raises
    ``NotAtOnce``: then it is for a thread (``aio.py``)."""

    __slots__ = ("kept",)

    def __init__(self, cluster: Cluster) -> None:
        super().__init__(cluster)
        #: Handles that read this way, by database and collection.
        self.kept: dict[tuple[str, str], Collection] = {}

    def _read(self) -> Snapshot:
        return self._cluster._snapshot(at_once=True)

    def _look(self) -> Snapshot:
        self._cluster._check_open()
        return self._cluster._engine.snapshot(True)

    def _write(self, op: Operation[T], sync: bool | None = None) -> T:
        raise NotAtOnce


class _Deleted:
    """What a write set holds for a key the transaction deleted."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "DELETED"


DELETED = _Deleted()
Entry = bytes | _Deleted


@dataclass(frozen=True, slots=True)
class _TreeWrites:
    """A transaction's writes to one tree."""

    #: The transaction dropped the tree: the snapshot's contents are gone.
    dropped: bool
    entries: SortedMap[Entry]
    #: The transaction creates the tree (after dropping it, if ``dropped``).
    created: bool = False


def _merge(
    stored: Iterable[tuple[bytes, bytes]],
    first: tuple[bytes, Entry],
    others: Iterator[tuple[bytes, Entry]],
    reverse: bool,
) -> Iterator[tuple[bytes, bytes]]:
    """Two runs that are sorted the same way as one: what is stored, and what the
    transaction has written, ``first`` and then the ``others``. Where both have a
    key, what was written holds. It takes no more of either than is asked for."""
    mine: tuple[bytes, Entry] | None = first
    for entry in stored:
        key = entry[0]
        while mine is not None and (mine[0] > key if reverse else mine[0] < key):
            if not isinstance(mine[1], _Deleted):
                yield mine[0], mine[1]
            mine = next(others, None)
        if mine is None or mine[0] != key:
            yield entry
            continue
        if not isinstance(mine[1], _Deleted):
            yield mine[0], mine[1]
        mine = next(others, None)
    while mine is not None:
        if not isinstance(mine[1], _Deleted):
            yield mine[0], mine[1]
        mine = next(others, None)


class _TxnView:
    """A transaction's reads: its snapshot, overlaid with its own writes."""

    __slots__ = ("_snapshot", "_txn", "_writes")

    def __init__(
        self, txn: Transaction, snapshot: Snapshot, writes: dict[TreeId, _TreeWrites]
    ) -> None:
        self._txn = txn
        self._snapshot = snapshot
        self._writes = writes

    @property
    def ts(self) -> int:
        return self._snapshot.ts

    def _tree(self, tree: TreeId) -> _TreeWrites | None:
        self._txn._check_active()
        return self._writes.get(tree)

    def get(self, tree: TreeId, key: bytes) -> bytes | None:
        writes = self._tree(tree)
        if writes is not None:
            value = writes.entries.get(key)
            if value is not None:
                return None if isinstance(value, _Deleted) else value
            if writes.dropped:
                return None
        return self._snapshot.get(tree, key)

    def get_many(self, tree: TreeId, keys: list[bytes]) -> list[bytes | None]:
        writes = self._tree(tree)
        if writes is None:
            return self._snapshot.get_many(tree, keys)
        own = [writes.entries.get(key) for key in keys]
        others = [key for key, value in zip(keys, own, strict=True) if value is None]
        stored: Iterator[bytes | None]
        if writes.dropped:
            stored = iter([None] * len(others))
        else:
            stored = iter(self._snapshot.get_many(tree, others) if others else ())
        values: list[bytes | None] = []
        for value in own:
            if value is not None:
                values.append(None if isinstance(value, _Deleted) else value)
                continue
            try:
                values.append(next(stored))
            except StopIteration:  # they were too big for one part, and so is this one
                break
        return values

    def scan(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, bytes]]:
        if self._tree(tree) is None:
            return self._snapshot.scan(tree, lo, hi, reverse=reverse, limit=limit)
        return islice(self._scan(tree, lo, hi, reverse, limit), limit)

    def _scan(
        self, tree: TreeId, lo: bytes | None, hi: bytes | None, reverse: bool, limit: int | None
    ) -> Iterator[tuple[bytes, bytes]]:
        """:meth:`scan` part by part, so that few entries cost little, however many
        the transaction has written."""
        size = _PART if limit is None else min(limit, _PART)
        while True:
            entries, resume = self.chunk(tree, lo, hi, reverse=reverse, limit=size)
            yield from entries
            if resume is None:
                return
            lo, hi = (lo, resume) if reverse else (resume, hi)
            size = min(4 * size, _PART)  # it may have deleted those that come first

    def chunk(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int,
    ) -> tuple[list[tuple[bytes, bytes]], bytes | None]:
        writes = self._tree(tree)
        if writes is None:
            return self._snapshot.chunk(tree, lo, hi, reverse=reverse, limit=limit)
        stored: list[tuple[bytes, bytes]] = []
        resume: bytes | None = None
        if not writes.dropped:
            stored, resume = self._snapshot.chunk(tree, lo, hi, reverse=reverse, limit=limit)
        # This part goes no further than the snapshot's: what the transaction has
        # written beyond that belongs to the next one.
        if resume is not None:
            lo, hi = (resume, hi) if reverse else (lo, resume)
        own = writes.entries.scan(lo, hi, reverse)
        first = next(own, None)
        if first is None:
            return stored, resume
        entries = list(islice(_merge(stored, first, own, reverse), limit))
        if len(entries) < limit:
            return entries, resume
        last = entries[-1][0]  # there may be more before the snapshot's part ends
        return entries, last if reverse else last + b"\x00"

    def select(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int,
        looks: int,
        matcher: Matcher | None = None,
        docs: bool = True,
        records: TreeId | None = None,
        into: Grouper | Sorter | None = None,
    ) -> Selected:
        written = self._tree(tree) is not None or records in self._writes
        if written:
            select = partial(select_from_chunk, self)
        else:
            select = partial(self._snapshot.select, into=into)
        return select(
            tree,
            lo,
            hi,
            reverse=reverse,
            limit=limit,
            looks=looks,
            matcher=matcher,
            docs=docs,
            records=records,
        )

    def documents(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int,
        looks: int,
        matcher: Matcher | None = None,
        records: TreeId | None = None,
        decoder: Decoder,
    ) -> Documents | None:
        written = self._tree(tree) is not None or records in self._writes
        documents = partial(documents_from_select, self) if written else self._snapshot.documents
        return documents(
            tree,
            lo,
            hi,
            reverse=reverse,
            limit=limit,
            looks=looks,
            matcher=matcher,
            records=records,
            decoder=decoder,
        )

    def count(
        self,
        tree: TreeId,
        check: Callable[[], None] | None = None,
        *,
        lo: bytes | None = None,
        hi: bytes | None = None,
        most: int | None = None,
    ) -> int:
        writes = self._tree(tree)
        if writes is None:
            return self._snapshot.count(tree, check, lo=lo, hi=hi, most=most)
        change = 0
        for entries in batched(writes.entries.scan(lo, hi), _PART, strict=False):
            if check is not None:
                check()
            there: Iterable[bool] = repeat(False)
            if not writes.dropped:
                there = self._stored(tree, [key for key, _ in entries])
            for (_, value), existed in zip(entries, there, strict=False):
                if isinstance(value, _Deleted):
                    change -= existed
                else:
                    change += not existed
        if writes.dropped:
            count = change
        else:
            enough = None if most is None else max(most - change, 0)
            count = self._snapshot.count(tree, check, lo=lo, hi=hi, most=enough) + change
        return count if most is None else min(count, most)

    def _stored(self, tree: TreeId, keys: list[bytes]) -> Iterator[bool]:
        """Whether the snapshot has these ``keys``."""
        while keys:
            values = self._snapshot.get_many(tree, keys)
            yield from (value is not None for value in values)
            keys = keys[len(values) :]  # it can stop before the last one

    @property
    def released(self) -> bool:
        return not self._txn.active

    def release(self) -> None:
        """Nothing to do: the transaction owns the snapshot."""

    def expire(self, message: str) -> None:
        """Nothing to do: the transaction expires on its own (``max_txn_duration``)."""

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        pass


class Transaction:
    """Operations that are applied together or not at all, with snapshot isolation:
    ``txn["shop"]["orders"].insert_one(...)``.

    Reads see the database as it was when the transaction began, plus the
    transaction's own writes. Writes are buffered privately and applied
    atomically at commit. If another transaction committed a write to the
    same records first, commit raises ``WriteConflict`` and applies nothing.

    Use it as a context manager: leaving the block commits, unless you have called
    ``rollback()`` in it, and an exception rolls back.
    ``cluster.run_transaction()`` also retries conflicts. A
    transaction belongs to one thread (or task): using it from two at once
    raises ``InvalidOperation``.
    """

    _in_transaction = True

    def __init__(self, cluster: Cluster) -> None:
        self._cluster = cluster
        self._snapshot = cluster._snapshot("transaction")
        self._started = time.monotonic()
        self._began = _dt.datetime.now(_dt.UTC)
        self._writes: dict[TreeId, _TreeWrites] = {}
        self._checks: dict[tuple[TreeId, bytes], None] = {}
        self._size = 0
        # Write-set maps change in place for this token; a frozen view gets a
        # new token, so later writes copy instead of changing what it holds.
        self._token = object()
        self._state = "active"
        self._guard = threading.Lock()
        self._user: int | None = None  # the thread inside an operation
        self._depth = 0

    # --- public API ------------------------------------------------------------------------

    @property
    def cluster(self) -> Cluster:
        """The cluster that it belongs to."""
        return self._cluster

    @property
    def active(self) -> bool:
        """True until the transaction commits or rolls back."""
        return self._state == "active"

    def database(self, name: str) -> Database:
        """A handle to a database whose operations run in this transaction."""
        from .database import Database

        return Database(self._cluster, validate_database_name(name), self)

    def __getitem__(self, name: str) -> Database:
        return self.database(name)

    def list_databases(self) -> list[str]:
        """The names of the databases, as the transaction sees them."""
        with self._read() as view:
            return _catalog.list_dbs(view)

    def commit(self) -> None:
        """Apply every write atomically. Raises ``WriteConflict``, and applies
        nothing, if another transaction committed a conflicting write first.
        The transaction is over either way."""
        self._enter()
        try:
            self._check_active()
            batch = self._batch()
            if batch.writes:
                gate = self._cluster._gate
                gate.enter_shared()
                try:
                    if self._snapshot.released:  # its time ended while it waited there
                        self._check_active()
                    self._cluster._commit(batch, self._snapshot.ts)
                finally:
                    gate.exit_shared()
            self._finish("committed")
        except BaseException:
            self._finish("rolled back")
            raise
        finally:
            self._exit()

    def rollback(self) -> None:
        """Discard every write. Does nothing if the transaction is already over."""
        self._enter()
        try:
            self._finish("rolled back")
        finally:
            self._exit()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            self.rollback()
        elif not self._ended:
            self.commit()

    def __repr__(self) -> str:
        return f"<Transaction {self._state} at ts {self._snapshot.ts}>"

    @property
    def _ended(self) -> bool:
        """Whether it was committed or rolled back by hand, in its block."""
        return self._state in ("committed", "rolled back")

    # --- the context protocol -----------------------------------------------------------

    def _now(self) -> _dt.datetime:
        """When the transaction began: what it sees does not expire under it."""
        return self._began

    def _read(self) -> _TxnView:
        """A frozen view: later writes of the transaction do not change it."""
        self._enter()
        try:
            self._check_active()
            self._token = object()
            return _TxnView(self, self._snapshot, dict(self._writes))
        finally:
            self._exit()

    _look = _read

    def _committed(self, view: Snapshot) -> Snapshot:
        return self._snapshot

    def _write(self, op: Operation[T]) -> T:
        self._enter()
        try:
            self._check_active()
            # Nothing is staged while ``op`` runs, so it can read the live write set.
            limit = self._cluster.config.max_write_set
            batch = WriteBatch(limit - self._size, lambda: _too_large(limit))
            result = op(_TxnView(self, self._snapshot, self._writes), batch)
            try:
                self._stage(batch)
            except BaseException:  # interrupted (Ctrl+C) with half of it staged
                self._finish("rolled back")
                raise
            return result
        finally:
            self._exit()

    # --- for the functions that run in it (``_functions.py``) ---------------------------

    def _save(self) -> tuple[dict[TreeId, _TreeWrites], int]:
        """What it has written so far, for :meth:`_undo`."""
        self._enter()
        try:
            self._check_active()
            self._token = object()  # from now on, writes copy what this holds
            return dict(self._writes), self._size
        finally:
            self._exit()

    def _undo(self, saved: tuple[dict[TreeId, _TreeWrites], int]) -> None:
        """Forget what it has written since ``saved``. What the commit depends on
        stays: at worst, it conflicts with more than it has to."""
        self._enter()
        try:
            if self._state == "active":
                self._token = object()
                self._writes, self._size = dict(saved[0]), saved[1]
        finally:
            self._exit()

    def _newest(self, tree: TreeId, key: bytes, value: bytes) -> bytes | None:
        """What is stored under ``key`` by now, or ``None`` if it was deleted.
        ``value`` is what a view of this transaction had there."""
        writes = self._writes.get(tree)
        if writes is None:
            return value
        written = writes.entries.get(key)
        if written is None:
            return None if writes.dropped else value
        return None if isinstance(written, _Deleted) else written

    def _depend_on(self, tree: TreeId, key: bytes) -> None:
        """If it writes anything, the commit conflicts with changes of ``key``."""
        self._checks[(tree, key)] = None

    # --- internals ----------------------------------------------------------------------

    def _check_active(self) -> None:
        if self._state == "active":
            limit = self._cluster.config.max_txn_duration
            if time.monotonic() - self._started <= limit and not self._snapshot.released:
                return
            self._finish("expired")
        if self._state == "expired":
            raise TransactionExpired(_expired_message(self._cluster.config.max_txn_duration))
        raise InvalidOperation(f"the transaction is over ({self._state})")

    def _enter(self) -> None:
        me = threading.get_ident()
        with self._guard:
            if self._user is not None and self._user != me:
                raise InvalidOperation(
                    "a transaction belongs to one thread, and another thread is using it"
                )
            self._user = me
            self._depth += 1

    def _exit(self) -> None:
        with self._guard:
            self._depth -= 1
            if not self._depth:
                self._user = None

    def _stage(self, batch: WriteBatch) -> None:
        """Add an operation's batch to the write set."""
        # Every staged write counts, rewrites of a key included: a bound on
        # the memory the write set can take, not its exact size. The batch
        # itself refused to grow past what ``max_write_set`` leaves.
        self._size += batch.size
        token = self._token
        for op in batch:
            if isinstance(op, Check):
                self._checks[(op.tree, op.key)] = None
                continue
            if isinstance(op, DropTree):
                self._writes[op.tree] = _TreeWrites(True, SortedMap())
                continue
            if isinstance(op, CreateTree):
                staged = self._writes.get(op.tree) or _TreeWrites(False, SortedMap())
                self._writes[op.tree] = replace(staged, created=True)
                continue
            current = self._writes.get(op.tree)
            if current is None:
                current = _TreeWrites(False, SortedMap())
            value: Entry = DELETED if isinstance(op, Delete) else op.value
            entries = current.entries.set(op.key, value, token)
            if entries is not current.entries:
                self._writes[op.tree] = _TreeWrites(current.dropped, entries, current.created)

    def _batch(self) -> WriteBatch:
        """The write set as one batch for the engine."""
        batch = WriteBatch()
        for tree, writes in self._writes.items():
            if writes.dropped:
                batch.drop_tree(tree)
            if writes.created:
                batch.create_tree(tree)
            for key, value in writes.entries.scan():
                if isinstance(value, _Deleted):
                    batch.delete(tree, key)
                else:
                    batch.put(tree, key, value)
        if batch.writes:
            for tree, key in self._checks:
                batch.check(tree, key)
        return batch

    def _finish(self, state: str) -> None:
        if self._state != "active":
            return
        self._state = state
        self._writes = {}
        self._checks = {}
        self._snapshot.release()
