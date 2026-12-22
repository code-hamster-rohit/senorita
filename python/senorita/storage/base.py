"""Storage engine interface, version 2 (readme section 8.2; M3 design section 7.1).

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
from typing import Protocol, Self, runtime_checkable

from ..errors import ResourceLimitExceeded

__all__ = [
    "CHUNK_BYTES",
    "Check",
    "CreateTree",
    "Delete",
    "DropTree",
    "Put",
    "Snapshot",
    "StorageEngine",
    "TreeId",
    "WriteBatch",
    "WriteOp",
]

TreeId = int
Entry = tuple[bytes, bytes]
"""A key and its value."""

#: A chunk of entries ends once it holds this much (see ``Snapshot.chunk``),
#: so reading a collection of big records takes no more memory than others.
CHUNK_BYTES = 4 * 2**20
#: Stored versions a count looks at before it lets commits in.
COUNT_SLICE = 4_096


@dataclass(frozen=True, slots=True)
class Put:
    """Write ``value`` under ``key``."""

    tree: TreeId
    key: bytes
    value: bytes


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


WriteOp = Put | Delete | CreateTree | DropTree | Check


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
        self.ops: list[WriteOp] = []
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

    def __len__(self) -> int:
        return len(self.ops)

    def __iter__(self) -> Iterator[WriteOp]:
        return iter(self.ops)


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
        """The values of the first ``keys``: all of them, or fewer once those
        read hold ``CHUNK_BYTES``, but at least one."""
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
        """The first entries, about ``limit`` of them, or fewer if they are
        big (``CHUNK_BYTES``), and where the next chunk starts: pass that as
        ``lo``, or as ``hi`` when ``reverse``. ``None`` means this was the
        last one. A chunk can be empty without being the last."""
        ...

    def count(self, tree: TreeId, check: Callable[[], None] | None = None) -> int:
        """Keys in ``tree``. A long count calls ``check`` now and then, which
        may raise to stop it."""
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


@runtime_checkable
class StorageEngine(Protocol):
    """Where a cluster keeps its trees. See the module for what one must promise."""

    #: Its name, which ``stats()`` shows.
    name: str
    #: A batch with more bytes than this cannot be committed (``None``: no
    #: such limit). A smaller one may still be too big.
    max_batch_bytes: int | None

    def snapshot(self) -> Snapshot:
        """Register a snapshot of the newest committed state."""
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
