"""In-memory storage engine: for tests, caches and the semantic reference.

Each tree is a persistent sorted map (``_pmap``): a write copies only the
nodes on one root-to-leaf path and shares the rest, so writes stay O(log n)
however many snapshots are alive. A commit makes a new table of the trees, and
puts it in the place of the old one at the end: a snapshot only holds the table
of its moment. So its readers never see later writes, and need no lock.

Commits follow the btree engine exactly (M3 design, section 6): timestamps
count commits; with ``read_ts``, a commit fails with ``WriteConflict`` if a
later commit wrote one of its keys or created or dropped one of its trees;
deleting a missing key or dropping a missing tree writes nothing. A commit is
visible as soon as it returns.

Nothing is durable: data is lost when the process exits.
"""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from itertools import islice
from threading import get_ident
from time import perf_counter
from typing import TYPE_CHECKING, Self

from ..errors import InvalidOperation, TransactionExpired, ValidationError, WriteConflict
from ._pmap import SortedMap
from .base import (
    AT_ONCE,
    AT_ONCE_BYTES,
    AT_ONCE_ENTRIES,
    COUNT_SLICE,
    Check,
    CreateTree,
    Delete,
    Documents,
    DropTree,
    Entry,
    NotAtOnce,
    Put,
    Selected,
    TreeId,
    WriteBatch,
    documents_from_select,
    select_from_chunk,
)

if TYPE_CHECKING:
    from .._core import Decoder, Grouper, Matcher, Sorter

__all__ = ["MemoryEngine"]

type Trees = dict[TreeId, SortedMap[bytes]]

#: Prune forgotten deletions once this many are pending (see ``_prune``).
_PRUNE_AT = 1024


class _Snapshot:
    """The trees as they were at commit ``ts`` (immutable, so reads may stream)."""

    __slots__ = ("__weakref__", "_engine", "_expired", "_id", "_released", "_trees", "ts")

    def __init__(
        self,
        engine: MemoryEngine,
        trees: Trees,
        ts: int,
        snapshot_id: int,
    ) -> None:
        self._engine = engine
        self._trees = trees
        self.ts = ts
        self._id = snapshot_id
        self._released = False
        self._expired: str | None = None  # why it expired: the error to raise

    def _tree(self, tree: TreeId) -> SortedMap[bytes] | None:
        if self._released:
            if self._expired is not None:
                raise TransactionExpired(self._expired)
            raise InvalidOperation("the snapshot was released")
        if self._engine._closed:
            raise InvalidOperation("storage engine is closed")
        return self._trees.get(tree)

    def get(self, tree: TreeId, key: bytes) -> bytes | None:
        t = self._tree(tree)
        return None if t is None else t.get(key)

    def get_many(self, tree: TreeId, keys: list[bytes]) -> list[bytes | None]:
        t = self._tree(tree)
        return [None] * len(keys) if t is None else list(map(t.get, keys))  # nothing is copied

    def scan(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int | None = None,
    ) -> Iterator[Entry]:
        t = self._tree(tree)
        if t is None:
            return iter(())
        return islice(t.scan(lo, hi, reverse), limit)

    def chunk(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int,
    ) -> tuple[list[Entry], bytes | None]:
        # Nothing is copied, so big values need no limit of their own.
        rows = list(self.scan(tree, lo, hi, reverse=reverse, limit=limit))
        if len(rows) < limit:
            return rows, None
        last = rows[-1][0]
        return rows, last if reverse else last + b"\x00"  # the smallest key after it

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
        return select_from_chunk(
            self,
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
        return documents_from_select(
            self,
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
        t = self._tree(tree)
        if t is None:
            return 0
        if lo is None and hi is None:  # no walk, so nothing to check
            return len(t) if most is None else min(len(t), most)
        total = 0
        entries = islice(t.scan(lo, hi), most)
        while some := sum(1 for _ in islice(entries, COUNT_SLICE)):
            total += some
            if check is not None:
                check()
        return total

    @property
    def released(self) -> bool:
        return self._released

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._engine._forget(self._id)

    def expire(self, message: str) -> None:
        if not self._released:
            self._expired = message
        self.release()

    def __del__(self) -> None:
        # Garbage-collected without release(): release it now.
        self.release()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


class _ForLoop(_Snapshot):
    """One that the thread of an event loop asked for (see ``StorageEngine.snapshot``)."""

    __slots__ = ("_thread", "_until")

    def __init__(self, engine: MemoryEngine, trees: Trees, ts: int, snapshot_id: int) -> None:
        super().__init__(engine, trees, ts, snapshot_id)
        self._thread = get_ident()
        self._until = perf_counter() + AT_ONCE

    @property
    def at_once(self) -> bool:
        return get_ident() == self._thread

    def _tree(self, tree: TreeId) -> SortedMap[bytes] | None:
        if self.at_once and perf_counter() > self._until:
            raise NotAtOnce
        return super()._tree(tree)

    def _if_small[T](self, found: T, values: Iterable[bytes | None]) -> T:
        if self.at_once and sum(map(len, filter(None, values))) >= AT_ONCE_BYTES:
            raise NotAtOnce
        return found

    def get(self, tree: TreeId, key: bytes) -> bytes | None:
        value = super().get(tree, key)
        return self._if_small(value, (value,))

    def get_many(self, tree: TreeId, keys: list[bytes]) -> list[bytes | None]:
        if self.at_once and len(keys) > AT_ONCE_ENTRIES:
            raise NotAtOnce
        values = super().get_many(tree, keys)
        return self._if_small(values, values)

    def chunk(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int,
    ) -> tuple[list[Entry], bytes | None]:
        if self.at_once:
            limit = min(limit, AT_ONCE_ENTRIES)
        found = super().chunk(tree, lo, hi, reverse=reverse, limit=limit)
        return self._if_small(found, (value for _, value in found[0]))

    def count(
        self,
        tree: TreeId,
        check: Callable[[], None] | None = None,
        *,
        lo: bytes | None = None,
        hi: bytes | None = None,
        most: int | None = None,
    ) -> int:
        if self.at_once and (lo is not None or hi is not None):
            most = min(AT_ONCE_ENTRIES + 1, AT_ONCE_ENTRIES + 1 if most is None else most)
            count = super().count(tree, check, lo=lo, hi=hi, most=most)
            if count > AT_ONCE_ENTRIES:
                raise NotAtOnce
            return count
        return super().count(tree, check, lo=lo, hi=hi, most=most)


class MemoryEngine:
    """The trees in memory, as sorted maps. They are gone once it is closed."""

    name = "memory"

    def __init__(self) -> None:
        self.max_batch_bytes: int | None = None
        self._lock = threading.Lock()
        # Never changed: a commit puts another one here.
        self._trees: Trees = {}
        self._ts = 0
        self._closed = False
        # For conflict checks: when each key of each tree was last written
        # (its current incarnation only), and when each tree was last created
        # or dropped.
        self._key_ts: dict[TreeId, dict[bytes, int]] = {}
        self._tree_ts: dict[TreeId, int] = {}
        # Deleted keys and dropped trees, oldest first, as (ts, tree, key or
        # None). Their entries above matter only to snapshots older than the
        # deletion; ``_prune`` forgets them once no snapshot is that old.
        self._dead: deque[tuple[int, TreeId, bytes | None]] = deque()
        self._prune_at = _PRUNE_AT
        self._snapshots: dict[int, int] = {}  # id -> ts
        self._next_id = 0
        # Snapshots released since the registry was last tidied. Release can
        # happen inside a garbage collection while this thread holds
        # ``_lock``, so it only appends here (atomic) and never locks.
        self._released: deque[int] = deque()
        # Commits must not use a read_ts below this: pruning may have
        # forgotten the conflicts such a commit would need to see.
        self._horizon = 0

    @property
    def closed(self) -> bool:
        return self._closed

    def _check_open(self) -> None:
        if self._closed:
            raise InvalidOperation("storage engine is closed")

    # --- snapshots ----------------------------------------------------------------------

    def snapshot(self, at_once: bool = False) -> _Snapshot:
        if not self._lock.acquire(blocking=not at_once):
            raise NotAtOnce  # a commit holds it
        try:
            self._check_open()
            self._tidy_registry()
            self._next_id += 1
            self._snapshots[self._next_id] = self._ts
            made = _ForLoop if at_once else _Snapshot
            return made(self, self._trees, self._ts, self._next_id)
        finally:
            self._lock.release()

    def _forget(self, snapshot_id: int) -> None:
        self._released.append(snapshot_id)

    def _tidy_registry(self) -> None:
        """Drop released snapshots from the registry. Call with ``_lock`` held."""
        while self._released:
            self._snapshots.pop(self._released.popleft(), None)

    # --- commits ------------------------------------------------------------------------

    def commit(self, batch: WriteBatch, read_ts: int | None, *, sync: bool | None = None) -> int:
        # Validate first, so a bad op cannot leave the batch half-applied.
        for op in batch:
            if isinstance(op, Put):
                if not (isinstance(op.key, bytes) and isinstance(op.value, bytes)):
                    raise TypeError("keys and values must be bytes")
            elif isinstance(op, (Delete, Check)) and not isinstance(op.key, bytes):
                raise TypeError("keys must be bytes")
        with self._lock:
            self._check_open()
            if read_ts is not None:
                self._check_read_ts(read_ts)
            if not batch.writes:
                return self._ts
            if read_ts is not None:
                self._validate(batch, read_ts)
            ts = self._ts + 1
            owner = object()  # this commit may edit the nodes it creates in place
            trees = self._trees.copy()
            try:
                for op in batch:
                    if isinstance(op, Put):
                        self._put(trees, op, ts, owner)
                    elif isinstance(op, Delete):
                        self._delete(trees, op, ts, owner)
                    elif isinstance(op, DropTree):
                        self._drop(trees, op, ts)
                    elif isinstance(op, CreateTree):
                        self._create(trees, op, ts)
                    # A Check is validated above and never written.
                self._trees = trees
            finally:
                # Ctrl+C can come at any point. Then nothing of the batch is there,
                # and what was noted about its keys is that of an empty commit.
                self._ts = ts
            if len(self._dead) >= self._prune_at:
                self._prune()
                # A long-lived snapshot can keep entries alive: wait for the
                # backlog to double before trying again.
                self._prune_at = max(_PRUNE_AT, 2 * len(self._dead))
            return ts

    def _check_read_ts(self, read_ts: int) -> None:
        if read_ts > self._ts:
            raise ValidationError(
                f"timestamp {read_ts} is in the future: the newest commit is {self._ts}"
            )
        if read_ts < self._horizon:
            raise InvalidOperation(
                f"snapshot too old: timestamp {read_ts} is older than {self._horizon}, the "
                "oldest one still checked for conflicts. Keep the snapshot registered until "
                "the batch built from it is committed"
            )

    def _validate(self, batch: WriteBatch, read_ts: int) -> None:
        """First committer wins (same rules as the btree engine)."""
        for op in batch:
            tree_ts = self._tree_ts.get(op.tree, 0)
            if tree_ts > read_ts:
                raise WriteConflict(
                    f"tree {op.tree} was created or dropped by a commit at timestamp {tree_ts}, "
                    f"after this batch's snapshot at {read_ts}; retry on a new snapshot"
                )
            if isinstance(op, (DropTree, CreateTree)):
                continue
            key_ts = self._key_ts.get(op.tree, {}).get(op.key, 0)
            if key_ts > read_ts:
                raise WriteConflict(
                    f"a key this batch writes in tree {op.tree} was written by a commit at "
                    f"timestamp {key_ts}, after this batch's snapshot at {read_ts}; retry on a "
                    "new snapshot"
                )

    def _put(self, trees: Trees, op: Put, ts: int, owner: object) -> None:
        tree = trees.get(op.tree)
        if tree is None:
            tree = SortedMap[bytes]()
            self._tree_ts[op.tree] = ts
        trees[op.tree] = tree.set(op.key, op.value, owner)
        self._key_ts.setdefault(op.tree, {})[op.key] = ts

    def _delete(self, trees: Trees, op: Delete, ts: int, owner: object) -> None:
        tree = trees.get(op.tree)
        if tree is None:
            return  # no such tree: nothing written
        tree, removed = tree.delete(op.key, owner)
        if not removed:
            return  # no such key: nothing written
        trees[op.tree] = tree
        self._key_ts.setdefault(op.tree, {})[op.key] = ts
        self._dead.append((ts, op.tree, op.key))

    def _create(self, trees: Trees, op: CreateTree, ts: int) -> None:
        if op.tree in trees:
            return  # it exists: nothing written
        trees[op.tree] = SortedMap[bytes]()
        self._tree_ts[op.tree] = ts

    def _drop(self, trees: Trees, op: DropTree, ts: int) -> None:
        if trees.pop(op.tree, None) is None:
            return  # no such tree: nothing written
        self._tree_ts[op.tree] = ts
        self._key_ts.pop(op.tree, None)
        self._dead.append((ts, op.tree, None))

    # --- vacuum -------------------------------------------------------------------------

    def vacuum(self) -> None:
        with self._lock:
            self._check_open()
            self._prune()

    def vacuum_step(self, budget: int) -> bool:
        self.vacuum()  # cheap: only the conflict bookkeeping of deletions
        return True

    def _prune(self) -> None:
        """Forget deletions that no registered snapshot predates: a commit
        from such a snapshot could not conflict with them. Call with ``_lock``
        held."""
        self._tidy_registry()
        oldest = min(self._snapshots.values(), default=self._ts)
        self._horizon = max(self._horizon, oldest)
        dead = self._dead
        while dead and dead[0][0] <= oldest:
            ts, tree, key = dead.popleft()
            if key is None:
                if tree not in self._trees and self._tree_ts.get(tree) == ts:
                    del self._tree_ts[tree]
                continue
            keys, entries = self._key_ts.get(tree), self._trees.get(tree)
            if (
                keys is not None
                and keys.get(key) == ts
                and (entries is None or entries.get(key) is None)
            ):
                del keys[key]

    # --- lifecycle ----------------------------------------------------------------------

    def checkpoint(self) -> None:
        self._check_open()

    def close(self) -> None:
        with self._lock:
            self._closed = True
