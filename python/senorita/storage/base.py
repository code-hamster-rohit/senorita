"""Storage engine interface, version 2 (plan section 8.2; M3 design section 7.1).

Everything above the engine (records, indexes, the catalog) is expressed as
ordered byte keys in numbered trees. An engine offers two things:

* **Snapshots:** read views of the database as of one commit timestamp
  (``ts``). Later commits are never visible through a snapshot. Release a
  snapshot when done, or use it as a context manager: the engine keeps what
  a snapshot can read until it is released (or garbage-collected).
* **Commits:** a batch is applied atomically, all or nothing. With
  ``read_ts``, the timestamp of the snapshot the batch was built from, the
  commit fails with :class:`~senorita.errors.WriteConflict` if a commit after
  ``read_ts`` wrote one of the batch's keys, or created or dropped one of its
  trees: the first committer wins. Deleting a missing key or dropping a
  missing tree writes nothing.

``memory`` and ``btree`` implement it today, ``lsm`` later. Both pass one
shared test suite (``tests/test_engine.py``), so they cannot drift apart.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from itertools import repeat
from typing import TYPE_CHECKING, Any, Protocol, Self, runtime_checkable

from .._core import NotAtOnce
from ..errors import ResourceLimitExceeded, SenoritaError

if TYPE_CHECKING:
    from .._core import Decoder, Grouper, Matcher, Sorter

__all__ = [
    "CHUNK_BYTES",
    "Check",
    "CreateTree",
    "Delete",
    "Documents",
    "DropTree",
    "NotAtOnce",
    "Put",
    "Selected",
    "Snapshot",
    "StorageEngine",
    "TreeId",
    "WriteBatch",
    "WriteOp",
    "documents_from_select",
    "select_from_chunk",
]

TreeId = int
Entry = tuple[bytes, bytes]
"""A key and its value."""
Selected = tuple[list[Entry], list[int] | None, int, int, bytes | None]
"""What ``Snapshot.select`` returns."""
Documents = tuple[list[dict[str, Any]], Entry | None, int, bytes | None]
"""What ``Snapshot.documents`` returns."""

#: How long a thread that must not wait goes on reading from one snapshot, in seconds.
AT_ONCE = 0.00025
#: Entries that it reads at a time, and what they may hold.
AT_ONCE_ENTRIES = 1024
AT_ONCE_BYTES = 2**16

#: A chunk of entries ends once it holds this much (see ``Snapshot.chunk``),
#: so reading a collection of big records takes no more memory than others.
CHUNK_BYTES = 4 * 2**20
#: A part of ``Snapshot.documents`` ends sooner: until its records are decoded, no other
#: thread can run.
DOCUMENTS_BYTES = 2**19
#: Stored versions a count looks at before it lets commits in.
COUNT_SLICE = 4_096


@dataclass(frozen=True, slots=True)
class Put:
    """Write ``value`` under ``key``."""

    tree: TreeId
    key: bytes
    value: bytes


@dataclass(frozen=True, slots=True)
class PutMany:
    """Many puts of one tree in one operation: each of the ``values`` under its one of
    ``keys``. ``WriteBatch.__iter__`` makes single ones of it."""

    tree: TreeId
    keys: list[bytes]
    values: list[bytes]


@dataclass(frozen=True, slots=True)
class Delete:
    """Delete ``key``, if it is there."""

    tree: TreeId
    key: bytes


@dataclass(frozen=True, slots=True)
class CreateTree:
    """An empty tree, if there is none of that number: so that concurrent
    first writes into it conflict only on their keys. With ``read_ts``, the
    commit fails with ``WriteConflict`` if the tree was created or dropped
    after it."""

    tree: TreeId


@dataclass(frozen=True, slots=True)
class DropTree:
    """Delete a tree with all its keys, if it is there."""

    tree: TreeId


@dataclass(frozen=True, slots=True)
class Check:
    """Not a write: a key the batch's writes depend on. A commit with
    ``read_ts`` fails with ``WriteConflict`` if the key was written after it,
    as if the batch wrote the key, but nothing is written."""

    tree: TreeId
    key: bytes


@dataclass(frozen=True, slots=True)
class CheckMany:
    """Many checks of one tree in one operation, for engines that take them together.
    ``WriteBatch.__iter__`` makes single ones of it."""

    tree: TreeId
    keys: list[bytes]


WriteOp = Put | Delete | CreateTree | DropTree | Check
"""What a batch does, one after the other (``WriteBatch.__iter__``)."""


def _too_big_to_commit() -> Exception:
    return ResourceLimitExceeded(
        "the operation writes more than one commit can hold; change fewer records at a "
        "time, or raise cache_size"
    )


class WriteBatch:
    """An ordered list of writes that an engine applies atomically: all or nothing.

    With ``max_bytes``, a write that makes the batch bigger raises
    ``too_big()``: an operation that could never commit then stops before it
    has read everything.
    """

    __slots__ = ("_max_bytes", "_too_big", "ops", "size", "writes")

    def __init__(
        self,
        max_bytes: int | None = None,
        too_big: Callable[[], Exception] = _too_big_to_commit,
    ) -> None:
        #: The operations as they were added: many puts or checks can be one of them.
        self.ops: list[WriteOp | PutMany | CheckMany] = []
        #: Whether the batch changes anything (holds an op other than a check).
        self.writes = False
        #: Bytes of keys and values written; a key written twice counts twice.
        self.size = 0
        self._max_bytes = max_bytes
        self._too_big = too_big

    def _grow(self, size: int) -> None:
        self.size += size
        if self._max_bytes is not None and self.size > self._max_bytes:
            raise self._too_big()

    def put(self, tree: TreeId, key: bytes, value: bytes) -> None:
        """Write ``value`` under ``key``."""
        self._grow(len(key) + len(value))
        self.ops.append(Put(tree, key, value))
        self.writes = True

    def put_many(self, tree: TreeId, keys: list[bytes], values: list[bytes]) -> None:
        """:meth:`put` for each of ``keys`` and its value. The lists are for the batch: do
        not change them any more."""
        if len(keys) != len(values):
            raise ValueError("each key needs one value")
        if not keys:
            return
        self._grow(sum(map(len, keys)) + sum(map(len, values)))
        self.ops.append(PutMany(tree, keys, values))
        self.writes = True

    def delete(self, tree: TreeId, key: bytes) -> None:
        """Delete ``key``, if it is there."""
        self._grow(len(key))
        self.ops.append(Delete(tree, key))
        self.writes = True

    def create_tree(self, tree: TreeId) -> None:
        """Create an empty tree, if there is none (see :class:`CreateTree`)."""
        self.ops.append(CreateTree(tree))
        self.writes = True

    def drop_tree(self, tree: TreeId) -> None:
        """Delete a tree with all its keys, if it is there."""
        self.ops.append(DropTree(tree))
        self.writes = True

    def check(self, tree: TreeId, key: bytes) -> None:
        """Depend on ``key`` without writing it (see :class:`Check`)."""
        self.ops.append(Check(tree, key))

    def check_many(self, tree: TreeId, keys: list[bytes]) -> None:
        """:meth:`check` for each of ``keys``. The list is for the batch: do not change it
        any more."""
        self.ops.append(CheckMany(tree, keys))

    def __len__(self) -> int:
        many = PutMany, CheckMany
        return sum(len(op.keys) if isinstance(op, many) else 1 for op in self.ops)

    def __iter__(self) -> Iterator[WriteOp]:
        for op in self.ops:
            if isinstance(op, PutMany):
                yield from map(Put, repeat(op.tree), op.keys, op.values)
            elif isinstance(op, CheckMany):
                yield from map(Check, repeat(op.tree), op.keys)
            else:
                yield op


@runtime_checkable
class Snapshot(Protocol):
    """The database as of commit timestamp ``ts``.

    In ``scan`` and ``chunk``, ``lo`` is inclusive and ``hi`` exclusive;
    ``None`` means unbounded. Reading a released snapshot raises
    ``InvalidOperation``.
    """

    @property
    def ts(self) -> int:
        """The timestamp of the last commit that it sees."""
        ...

    def get(self, tree: TreeId, key: bytes) -> bytes | None:
        """The value of ``key``, or ``None``."""
        ...

    def get_many(self, tree: TreeId, keys: list[bytes]) -> list[bytes | None]:
        """The values of the first ``keys``: all of them, or fewer if they are
        big (``CHUNK_BYTES``) or take long to read, but at least one."""
        ...

    def scan(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int | None = None,
    ) -> Iterator[Entry]:
        """The entries in order, at most ``limit`` of them. It may read them
        all at once: use it only where they are known to be few."""
        ...

    def chunk(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int,
    ) -> tuple[list[Entry], bytes | None]:
        """The first entries, about ``limit`` of them, or fewer if they are big
        (``CHUNK_BYTES``) or take long to find, and where the next chunk starts:
        pass that as ``lo``, or as ``hi`` when ``reverse``. ``None`` means this
        was the last one. A chunk can be empty without being the last."""
        ...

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
        """A ``chunk`` without the entries that ``matcher`` rules out, which the
        engine need not even copy. It looks at about ``looks`` of them at most,
        and finds ``limit`` at most.

        With ``records``, ``tree`` is an index: the value of each entry is the
        key of a record in that tree. These records are searched instead, in
        the order of the index.

        Returns ``(entries, picks, sure, examined, resume)``. ``examined``
        entries were looked at, and ``picks`` says for each one returned which of
        them it is: ``i`` if it matches, ``~i`` if the Python predicate has to
        decide. ``None`` instead of a list, without a matcher: it has to decide
        them all. Without ``docs``, those that match are not returned but only
        counted: ``sure``. ``resume`` is as for ``chunk``.

        ``into`` gets the records that match (without a matcher: all of them), if the
        engine can do that without copying them, and they are only counted, too. From
        the first one on that it cannot take, or that the Python predicate has to
        decide, they are returned as without it."""
        ...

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
        """``select`` for somebody who wants all records that match (without a
        matcher: all of them), decoded by ``decoder``.

        Returns ``(records, last, examined, resume)``, where ``last`` is the last record as
        it is stored, with its key. ``None`` if the Python predicate has to decide on one
        of them, or if one is damaged: that part has to be read with ``select``."""
        ...

    def count(
        self,
        tree: TreeId,
        check: Callable[[], None] | None = None,
        *,
        lo: bytes | None = None,
        hi: bytes | None = None,
        most: int | None = None,
    ) -> int:
        """Keys in ``tree``, or in a range of it, or ``most`` if there are more. A long
        count calls ``check`` now and then, which may raise to stop it."""
        ...

    @property
    def released(self) -> bool:
        """Whether it was released, or has expired."""
        ...

    def release(self) -> None:
        """Let the engine forget this snapshot. Idempotent."""
        ...

    def expire(self, message: str) -> None:
        """Release it because it stayed open too long: reads then raise
        ``TransactionExpired(message)``."""
        ...

    def __enter__(self) -> Self: ...

    def __exit__(self, *exc: object) -> None: ...


def select_from_chunk(
    view: Snapshot,
    tree: TreeId,
    lo: bytes | None,
    hi: bytes | None,
    *,
    reverse: bool,
    limit: int,
    looks: int,
    matcher: Matcher | None,
    docs: bool,
    records: TreeId | None,
) -> Selected:
    """``Snapshot.select`` made of ``chunk`` and ``get_many``, for a view that has
    its entries as Python objects: only the matcher runs in the engine."""
    # With a matcher, look at more than ``limit``: few may match.
    most = limit if matcher is None else max(limit, looks // 16)
    entries, resume = view.chunk(tree, lo, hi, reverse=reverse, limit=most)
    rows: list[Entry | None] = [*entries]
    if records is not None and entries:
        keys = [key for _, key in entries]
        values = view.get_many(records, keys)
        # A snapshot has the record of each entry; if one is missing, pass over it.
        rows = [
            None if value is None else (key, value)
            for key, value in zip(keys, values, strict=False)
        ]
    if matcher is None:
        picks = [~i for i, row in enumerate(rows) if row is not None]
    else:
        picks = matcher.select(rows)
    if 0 < limit <= len(picks):
        del picks[limit:]
        examined = max(picks[-1], ~picks[-1]) + 1
    else:
        examined = len(rows)
    if examined < len(entries):  # the others are for the next part
        last = entries[examined - 1][0]
        resume = last if reverse else last + b"\x00"
    sure = 0
    if not docs:
        unsure = [pick for pick in picks if pick < 0]
        sure = len(picks) - len(unsure)
        picks = unsure
    found = [row for pick in picks if (row := rows[max(pick, ~pick)]) is not None]
    return found, None if matcher is None else picks, sure, examined, resume


def documents_from_select(
    view: Snapshot,
    tree: TreeId,
    lo: bytes | None,
    hi: bytes | None,
    *,
    reverse: bool,
    limit: int,
    looks: int,
    matcher: Matcher | None,
    records: TreeId | None,
    decoder: Decoder,
) -> Documents | None:
    """``Snapshot.documents`` made of ``select``."""
    rows, picks, _, examined, resume = view.select(
        tree,
        lo,
        hi,
        reverse=reverse,
        limit=limit,
        looks=looks,
        matcher=matcher,
        records=records,
    )
    if picks is not None and any(pick < 0 for pick in picks):
        return None
    try:
        found = [decoder.decode(raw) for _, raw in rows]
    except SenoritaError:
        return None
    return found, rows[-1] if rows else None, examined, resume


@runtime_checkable
class StorageEngine(Protocol):
    """Where a cluster keeps its trees. See the module for what one must promise."""

    #: Its name, which ``stats()`` shows.
    name: str
    #: A batch with more bytes than this cannot be committed (``None``: no
    #: such limit). A smaller one may still be too big.
    max_batch_bytes: int | None

    def snapshot(self, at_once: bool = False) -> Snapshot:
        """Register a snapshot of the newest committed state.

        ``at_once``: the thread that asks for it runs an event loop, which must not
        wait. Where a read by this thread would have to, or takes longer than a
        moment, it raises ``NotAtOnce``, and so may this method. Other threads can
        read the snapshot as usual. (It says so itself: its attribute ``at_once`` is
        true in that thread.)
        """
        ...

    def commit(self, batch: WriteBatch, read_ts: int | None, *, sync: bool | None = None) -> int:
        """Apply ``batch`` atomically and return its commit timestamp.

        ``read_ts`` is the timestamp of the snapshot the batch was built from:
        a later commit that wrote one of its keys (written or checked), or
        created or dropped one of its trees, makes it fail with
        ``WriteConflict``. ``None`` skips that check. A batch without writes
        (empty, or checks only) commits nothing and returns the newest
        timestamp.

        ``sync`` says when to return: once the commit is durable (``True``),
        or as soon as it is written (``False``: relaxed durability). ``None``
        follows the engine's configured mode. An engine with nothing to sync
        ignores it.
        """
        ...

    def vacuum(self) -> None:
        """Forget what no registered snapshot can read any more.

        Afterwards, commits whose ``read_ts`` is older than the oldest
        registered snapshot are refused with ``InvalidOperation``.
        """
        ...

    def vacuum_step(self, budget: int) -> bool:
        """Some vacuum work, about ``budget`` versions' worth; resumes where
        the last step stopped. Returns whether a whole pass is complete."""
        ...

    def checkpoint(self) -> None:
        """Write what is only in memory and in the log to where it stays."""
        ...

    def close(self) -> None:
        """Close the engine. Idempotent."""
        ...

    @property
    def closed(self) -> bool:
        """Whether it is closed."""
        ...
