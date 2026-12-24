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
import random
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from itertools import islice
from types import TracebackType
from typing import TYPE_CHECKING, Protocol, Self, TypeVar

from .._names import validate_database_name
from ..errors import InvalidOperation, TransactionExpired, TransactionTooLarge, WriteConflict
from ..storage import (
    CHUNK_BYTES,
    Check,
    CreateTree,
    Delete,
    DropTree,
    Snapshot,
    TreeId,
    WriteBatch,
)
from ..storage._pmap import SortedMap
from . import _catalog

if TYPE_CHECKING:
    from .cluster import Cluster
    from .database import Database

__all__ = ["AutoCommit", "Context", "Transaction"]

T = TypeVar("T")
Operation = Callable[[Snapshot, WriteBatch], T]

#: Optimistic attempts of a single operation before it runs alone.
_OPTIMISTIC_ATTEMPTS = 4
_BACKOFF_BASE = 0.0005  # seconds; doubles with every attempt
_BACKOFF_CAP = 0.05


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

    def _write(self, op: Operation[T]) -> T:
        """Run ``op`` (see the module docstring) and return its result."""
        ...

    def _committed(self, view: Snapshot) -> Snapshot:
        """What ``view``, given to an operation, shows of what is committed."""
        ...


class _Gate:
    """Keeps single operations from starving under contention.

    Operations run optimistically, many at once (*shared*). One that keeps
    conflicting runs *alone*: new operations, and the commits of explicit
    transactions, wait until it is done, so its next attempt cannot conflict.
    Contended hot spots are serialised; nothing else is. A thread that already
    holds the gate passes through, so nested use cannot deadlock.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._shared = 0
        self._exclusive = False
        self._waiting = 0  # threads waiting to run alone
        self._held = threading.local()

    def _depth(self) -> int:
        return getattr(self._held, "depth", 0)

    def enter_shared(self) -> None:
        if self._depth():
            self._held.depth += 1
            return
        with self._cond:
            while self._exclusive or self._waiting:
                self._cond.wait()
            self._shared += 1
        self._held.depth = 1

    def exit_shared(self) -> None:
        self._held.depth -= 1
        if self._held.depth:
            return
        with self._cond:
            self._shared -= 1
            if not self._shared:
                self._cond.notify_all()

    def enter_exclusive(self) -> bool:
        """Wait until no one else holds the gate, then hold it alone. Returns
        ``False`` (and holds nothing more) if this thread already holds it:
        waiting for itself would deadlock."""
        if self._depth():
            return False
        with self._cond:
            self._waiting += 1
            try:
                while self._exclusive or self._shared:
                    self._cond.wait()
            finally:
                self._waiting -= 1
                if not self._waiting:
                    self._cond.notify_all()  # if interrupted, let shared waiters in
            self._exclusive = True
        self._held.depth = 1
        return True

    def exit_exclusive(self) -> None:
        self._held.depth = 0
        with self._cond:
            self._exclusive = False
            self._cond.notify_all()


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

    def _committed(self, view: Snapshot) -> Snapshot:
        return view

    def _write(self, op: Operation[T]) -> T:
        gate = self._cluster._gate
        for attempt in range(_OPTIMISTIC_ATTEMPTS):
            if attempt:
                _backoff(attempt)
            gate.enter_shared()
            try:
                return self._attempt(op)
            except WriteConflict:
                pass
            finally:
                gate.exit_shared()
        # Still conflicting: run alone. Every other operation, and every
        # explicit commit, waits at the gate, so this attempt cannot conflict.
        if not gate.enter_exclusive():
            return self._attempt(op)  # nested in this thread's own operation
        try:
            return self._attempt(op)
        finally:
            gate.exit_exclusive()

    def _attempt(self, op: Operation[T]) -> T:
        with self._cluster._snapshot() as view:
            batch = WriteBatch(self._cluster._engine.max_batch_bytes)
            result = op(view, batch)
            if batch.writes:
                self._cluster._commit(batch, view.ts)
            return result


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
    base: Iterator[tuple[bytes, bytes]], overlay: list[tuple[bytes, Entry]], reverse: bool
) -> Iterator[tuple[bytes, bytes]]:
    """Merge two runs sorted the same way; ``overlay`` wins on equal keys."""
    i, n = 0, len(overlay)
    for key, value in base:
        while i < n and (overlay[i][0] > key if reverse else overlay[i][0] < key):
            k, v = overlay[i]
            i += 1
            if not isinstance(v, _Deleted):
                yield k, v
        if i < n and overlay[i][0] == key:
            k, v = overlay[i]
            i += 1
            if not isinstance(v, _Deleted):
                yield k, v
            continue
        yield key, value
    for k, v in overlay[i:]:
        if not isinstance(v, _Deleted):
            yield k, v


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
        if self._tree(tree) is None:
            return self._snapshot.get_many(tree, keys)
        values: list[bytes | None] = []
        size = 0
        for key in keys:
            value = self.get(tree, key)
            values.append(value)
            size += 0 if value is None else len(value)
            if size >= CHUNK_BYTES:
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
        writes = self._tree(tree)
        if writes is None:
            return self._snapshot.scan(tree, lo, hi, reverse=reverse, limit=limit)
        overlay = list(writes.entries.scan(lo, hi, reverse))
        if writes.dropped:
            base: Iterator[tuple[bytes, bytes]] = iter(())
        else:
            # Each deleted key can hide one entry of the snapshot.
            hidden = sum(isinstance(v, _Deleted) for _, v in overlay)
            base_limit = None if limit is None else limit + hidden
            base = self._snapshot.scan(tree, lo, hi, reverse=reverse, limit=base_limit)
        return islice(_merge(base, overlay, reverse), limit)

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
        base: list[tuple[bytes, bytes]] = []
        resume: bytes | None = None
        if not writes.dropped:
            base, resume = self._snapshot.chunk(tree, lo, hi, reverse=reverse, limit=limit)
        # The snapshot's chunk decides how far this one goes: the rest of the
        # write set belongs to the next one.
        if resume is not None:
            lo, hi = (resume, hi) if reverse else (lo, resume)
        overlay = list(writes.entries.scan(lo, hi, reverse))
        return list(_merge(iter(base), overlay, reverse)), resume

    def count(self, tree: TreeId, check: Callable[[], None] | None = None) -> int:
        writes = self._tree(tree)
        if writes is None:
            return self._snapshot.count(tree, check)
        count = 0 if writes.dropped else self._snapshot.count(tree, check)
        for key, value in writes.entries.scan():
            if check is not None:
                check()
            existed = not writes.dropped and self._snapshot.get(tree, key) is not None
            if isinstance(value, _Deleted):
                count -= existed
            else:
                count += not existed
        return count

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

    Use it as a context manager: leaving the block commits, and an exception
    rolls back. ``cluster.run_transaction()`` also retries conflicts. A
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
        if exc_type is None:
            self.commit()
        else:
            self.rollback()

    def __repr__(self) -> str:
        return f"<Transaction {self._state} at ts {self._snapshot.ts}>"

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
            self._stage(batch)
            return result
        finally:
            self._exit()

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
