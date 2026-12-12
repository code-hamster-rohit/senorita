"""Storage engine interface (readme section 8.2).

Everything above the engine (records, indexes, the catalog) is expressed as
ordered byte keys in numbered trees. Any engine that offers ordered reads and
atomic write batches can plug in: ``memory`` today, ``btree`` in M1, ``lsm`` later.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

__all__ = [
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


WriteOp = Put | Delete | DropTree


class WriteBatch:
    """An ordered list of writes that an engine applies atomically: all or nothing."""

    __slots__ = ("ops",)

    def __init__(self) -> None:
        self.ops: list[WriteOp] = []

    def put(self, tree: TreeId, key: bytes, value: bytes) -> None:
        self.ops.append(Put(tree, key, value))

    def delete(self, tree: TreeId, key: bytes) -> None:
        self.ops.append(Delete(tree, key))

    def drop_tree(self, tree: TreeId) -> None:
        self.ops.append(DropTree(tree))

    def __len__(self) -> int:
        return len(self.ops)

    def __iter__(self) -> Iterator[WriteOp]:
        return iter(self.ops)


@runtime_checkable
class Snapshot(Protocol):
    """A read view. ``lo`` is inclusive and ``hi`` exclusive; ``None`` means unbounded.

    ``limit`` caps how many entries ``scan`` returns (``None``: all).
    """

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


@runtime_checkable
class StorageEngine(Protocol):
    name: str

    def snapshot(self) -> Snapshot:
        """A stable, consistent view: later writes are never visible through it."""
        ...

    def writer_view(self) -> Snapshot:
        """A view of the newest state for the single writer.

        Valid only while the caller holds the cluster write lock, and not stable
        across :meth:`apply`: collect what you need, then apply.
        """
        ...

    def apply(self, batch: WriteBatch, *, sync: bool = True) -> int:
        """Apply the batch atomically; return its sequence number."""
        ...

    def checkpoint(self) -> None: ...

    def close(self) -> None: ...

    @property
    def closed(self) -> bool: ...
