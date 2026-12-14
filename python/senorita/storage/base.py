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

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol, Self, runtime_checkable

__all__ = [
    "Check",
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


@dataclass(frozen=True, slots=True)
class Put:
    tree: TreeId
    key: bytes
    value: bytes


@dataclass(frozen=True, slots=True)
class Delete:
    tree: TreeId
    key: bytes


@dataclass(frozen=True, slots=True)
class DropTree:
    tree: TreeId


@dataclass(frozen=True, slots=True)
class Check:
    """Not a write: a key the batch's writes depend on. A commit with
    ``read_ts`` fails with ``WriteConflict`` if the key was written after it,
    as if the batch wrote the key, but nothing is written."""

    tree: TreeId
    key: bytes


WriteOp = Put | Delete | DropTree | Check


class WriteBatch:
    """An ordered list of writes that an engine applies atomically: all or nothing."""

    __slots__ = ("ops", "writes")

    def __init__(self) -> None:
        self.ops: list[WriteOp] = []
        #: Whether the batch changes anything (holds an op other than a check).
        self.writes = False

    def put(self, tree: TreeId, key: bytes, value: bytes) -> None:
        self.ops.append(Put(tree, key, value))
        self.writes = True

    def delete(self, tree: TreeId, key: bytes) -> None:
        self.ops.append(Delete(tree, key))
        self.writes = True

    def drop_tree(self, tree: TreeId) -> None:
        self.ops.append(DropTree(tree))
        self.writes = True

    def check(self, tree: TreeId, key: bytes) -> None:
        self.ops.append(Check(tree, key))

    def __len__(self) -> int:
        return len(self.ops)

    def __iter__(self) -> Iterator[WriteOp]:
        return iter(self.ops)


@runtime_checkable
class Snapshot(Protocol):
    """The database as of commit timestamp ``ts``.

    In ``scan``, ``lo`` is inclusive and ``hi`` exclusive; ``None`` means
    unbounded, and ``limit`` caps how many entries are returned (``None``:
    all). Reading a released snapshot raises ``InvalidOperation``.
    """

    @property
    def ts(self) -> int: ...

    def get(self, tree: TreeId, key: bytes) -> bytes | None: ...

    def scan(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, bytes]]: ...

    def count(self, tree: TreeId) -> int: ...

    @property
    def released(self) -> bool: ...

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
    name: str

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

    def checkpoint(self) -> None: ...

    def close(self) -> None: ...

    @property
    def closed(self) -> bool: ...
