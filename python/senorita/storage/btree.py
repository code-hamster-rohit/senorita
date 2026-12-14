"""The durable ``btree`` engine (Rust core, ``senorita._core.BTreeEngine``).

Layout of a cluster directory::

    <dir>/data.sdb     pages
    <dir>/wal/*.wal    write-ahead log
    <dir>/LOCK         held (OS lock) while a process has the cluster open

The engine keeps versions of every key (MVCC). A snapshot registers its
timestamp with the engine, and every read through it sees the database as of
that timestamp. Every commit is one durable, atomic WAL transaction.

Queries stream: the planner reads a snapshot in growing chunks, and stops
as soon as it has what it needs. ``get_many`` batches point reads.
"""

from __future__ import annotations

import os
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Self

from .. import _core
from ..config import Config
from ..errors import InvalidOperation, TransactionExpired
from .base import Delete, DropTree, Put, TreeId, WriteBatch

__all__ = ["BTreeEngine"]

_PUT, _DELETE, _DROP, _CHECK = 0, 1, 2, 3


class _Snapshot:
    """A snapshot registered with the engine: reads see the state as of ``ts``."""

    __slots__ = ("__weakref__", "_core", "_expired", "_id", "_released", "ts")

    def __init__(self, core: _core.BTreeEngine) -> None:
        self._released = True  # until registered: __del__ must not release
        self._expired: str | None = None  # why it expired: the error to raise
        self._core = core
        self._id, self.ts = core.snapshot()
        self._released = False

    def _live(self) -> _core.BTreeEngine:
        if self._released:
            if self._expired is not None:
                raise TransactionExpired(self._expired)
            raise InvalidOperation("the snapshot was released")
        return self._core

    def get(self, tree: TreeId, key: bytes) -> bytes | None:
        return self._live().get(tree, key, self.ts)

    def scan(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, bytes]]:
        return iter(self._live().scan(tree, lo, hi, reverse, limit, self.ts))

    def count(self, tree: TreeId) -> int:
        return self._live().count(tree, self.ts)

    def get_many(self, tree: TreeId, keys: list[bytes]) -> list[bytes | None]:
        return self._live().get_many(tree, keys, self.ts)

    @property
    def released(self) -> bool:
        return self._released

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._core.release(self._id)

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


class BTreeEngine:
    name = "btree"

    def __init__(self, path: str | os.PathLike[str], *, create: bool, config: Config) -> None:
        self.path = Path(path)
        self._core = _core.BTreeEngine(
            str(self.path),
            create=create,
            page_size=config.page_size,
            cache_pages=config.cache_size // config.page_size,
            wal_segment_size=config.wal_segment_size,
            checkpoint_wal_size=config.checkpoint_wal_size,
            owner=f"pid {os.getpid()} on {socket.gethostname()}",
            durability=config.durability,
            sync_interval=config.sync_interval,
        )

    @property
    def closed(self) -> bool:
        return self._core.closed

    def snapshot(self) -> _Snapshot:
        if self._core.closed:
            raise InvalidOperation("storage engine is closed")
        return _Snapshot(self._core)

    def commit(self, batch: WriteBatch, read_ts: int | None, *, sync: bool | None = None) -> int:
        """Commit ``batch``; ``sync`` as in the storage protocol (``None``:
        the cluster's ``durability``)."""
        ops: list[tuple[int, int, bytes | None, bytes | None]] = []
        for op in batch:
            if isinstance(op, Put):
                ops.append((_PUT, op.tree, op.key, op.value))
            elif isinstance(op, Delete):
                ops.append((_DELETE, op.tree, op.key, None))
            elif isinstance(op, DropTree):
                ops.append((_DROP, op.tree, None, None))
            else:
                ops.append((_CHECK, op.tree, op.key, None))
        durability = None if sync is None else "group" if sync else "relaxed"
        return self._core.commit(ops, read_ts, durability)

    def vacuum(self) -> None:
        """Vacuum until a whole pass has run: a pass may already be under way,
        so finish it, then run one more."""
        passes = 0
        while passes < 2:
            if self._core.vacuum()["finished"]:
                passes += 1

    def vacuum_step(self, budget: int) -> bool:
        return bool(self._core.vacuum(budget)["finished"])

    def checkpoint(self) -> None:
        self._core.checkpoint()

    def check(self) -> dict[int, int]:
        """Verify every tree's structure; returns {tree: entry count}."""
        return self._core.check()

    def stats(self) -> dict[str, Any]:
        return self._core.stats()

    def close(self) -> None:
        self._core.close()
