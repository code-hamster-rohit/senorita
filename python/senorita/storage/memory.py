"""In-memory storage engine: for tests, caches and the M0 reference implementation.

Each tree is a sorted key list plus a dict. Snapshots use copy-on-write at tree
level: taking a snapshot marks every tree as shared, and the next write to a
shared tree copies it first, so snapshot readers never see later writes and
never need a lock while they iterate.

Nothing is durable: data is lost when the process exits.
"""

from __future__ import annotations

import threading
from bisect import bisect_left, insort
from collections.abc import Iterator
from itertools import islice

from ..errors import InvalidOperation
from .base import Delete, Put, Snapshot, TreeId, WriteBatch

__all__ = ["MemoryEngine"]


class _Tree:
    __slots__ = ("keys", "shared", "values")

    def __init__(self, keys: list[bytes] | None = None, values: dict[bytes, bytes] | None = None):
        self.keys: list[bytes] = keys if keys is not None else []
        self.values: dict[bytes, bytes] = values if values is not None else {}
        self.shared = False

    def copy(self) -> _Tree:
        return _Tree(list(self.keys), dict(self.values))

    def put(self, key: bytes, value: bytes) -> None:
        if key not in self.values:
            if not self.keys or key > self.keys[-1]:
                self.keys.append(key)  # fast path for increasing keys (UUIDv7)
            else:
                insort(self.keys, key)
        self.values[key] = value

    def delete(self, key: bytes) -> None:
        if self.values.pop(key, None) is not None:
            del self.keys[bisect_left(self.keys, key)]

    def scan(
        self, lo: bytes | None, hi: bytes | None, reverse: bool
    ) -> Iterator[tuple[bytes, bytes]]:
        keys, values = self.keys, self.values
        start = 0 if lo is None else bisect_left(keys, lo)
        stop = len(keys) if hi is None else bisect_left(keys, hi)
        indices = range(stop - 1, start - 1, -1) if reverse else range(start, stop)
        for i in indices:
            key = keys[i]
            yield key, values[key]


class _View:
    """Read access to a mapping of trees (a true snapshot, so reads may stream)."""

    __slots__ = ("_trees",)
    streaming = True

    def __init__(self, trees: dict[TreeId, _Tree]) -> None:
        self._trees = trees

    def get(self, tree: TreeId, key: bytes) -> bytes | None:
        t = self._trees.get(tree)
        return None if t is None else t.values.get(key)

    def scan(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, bytes]]:
        t = self._trees.get(tree)
        if t is None:
            return iter(())
        return islice(t.scan(lo, hi, reverse), limit)

    def count(self, tree: TreeId) -> int:
        t = self._trees.get(tree)
        return 0 if t is None else len(t.keys)


class MemoryEngine:
    name = "memory"

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._trees: dict[TreeId, _Tree] = {}
        self._seq = 0
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def _check_open(self) -> None:
        if self._closed:
            raise InvalidOperation("storage engine is closed")

    def snapshot(self) -> Snapshot:
        with self._lock:
            self._check_open()
            for tree in self._trees.values():
                tree.shared = True
            return _View(dict(self._trees))

    def writer_view(self) -> Snapshot:
        self._check_open()
        return _View(self._trees)

    def apply(self, batch: WriteBatch, *, sync: bool = True) -> int:
        # Validate first, so a bad op cannot leave the batch half-applied.
        for op in batch:
            if isinstance(op, Put) and not (
                isinstance(op.key, bytes) and isinstance(op.value, bytes)
            ):
                raise TypeError("keys and values must be bytes")
        with self._lock:
            self._check_open()
            for op in batch:
                if isinstance(op, Put):
                    self._writable(op.tree, create=True).put(op.key, op.value)  # type: ignore[union-attr]
                elif isinstance(op, Delete):
                    tree = self._writable(op.tree, create=False)
                    if tree is not None:
                        tree.delete(op.key)
                else:
                    self._trees.pop(op.tree, None)
            self._seq += 1
            return self._seq

    def _writable(self, tree_id: TreeId, *, create: bool) -> _Tree | None:
        tree = self._trees.get(tree_id)
        if tree is None:
            if not create:
                return None
            tree = self._trees[tree_id] = _Tree()
        elif tree.shared:
            tree = self._trees[tree_id] = tree.copy()  # snapshots keep the old object
        return tree

    def checkpoint(self) -> None:
        self._check_open()

    def close(self) -> None:
        with self._lock:
            self._closed = True
