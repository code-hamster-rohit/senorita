"""The durable ``btree`` engine (Rust core, ``senorita._core.BTreeEngine``).

Layout of a cluster directory::

    <dir>/data.sdb     pages
    <dir>/wal/*.wal    write-ahead log
    <dir>/LOCK         held (OS lock) while a process has the cluster open

The engine keeps versions of every key (MVCC). A snapshot registers its
timestamp with the engine, and every read through it sees the database as of
that timestamp. Every commit is one durable, atomic WAL transaction.

Until M3 step 4, snapshots report ``streaming = False``: the planner still
reads each query in one engine call (``get_many``, ``index_fetch`` or one
range scan) and filters in memory.
"""

from __future__ import annotations

import os
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Self

from .. import _core
from ..config import Config
from ..errors import InvalidOperation
from .base import Delete, DropTree, Put, TreeId, WriteBatch

__all__ = ["BTreeEngine"]

_PUT, _DELETE, _DROP, _CHECK = 0, 1, 2, 3


class _Snapshot:
    """A snapshot registered with the engine: reads see the state as of ``ts``."""

    __slots__ = ("_core", "_id", "_released", "ts")
    streaming = False

    def __init__(self, core: _core.BTreeEngine) -> None:
        self._released = True  # until registered: __del__ must not release
        self._core = core
        self._id, self.ts = core.snapshot()
        self._released = False

    def _live(self) -> _core.BTreeEngine:
        if self._released:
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

    def index_fetch(
        self,
        index: TreeId,
        primary: TreeId,
        ranges: list[tuple[bytes | None, bytes | None]],
        reverse: bool,
        dedupe: bool,
        limit: int | None = None,
    ) -> tuple[list[tuple[bytes, bytes]], int]:
        return self._live().index_fetch(index, primary, ranges, reverse, dedupe, limit, self.ts)

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._core.release(self._id)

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
        )

    @property
    def closed(self) -> bool:
        return self._core.closed

    def snapshot(self) -> _Snapshot:
        if self._core.closed:
            raise InvalidOperation("storage engine is closed")
        return _Snapshot(self._core)

    def commit(self, batch: WriteBatch, read_ts: int | None, *, sync: bool = True) -> int:
        """Commit durably (``sync=False`` is not supported yet: every commit syncs)."""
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
        return self._core.commit(ops, read_ts)

    def vacuum(self) -> None:
        """Vacuum until a whole pass has run: a pass may already be under way,
        so finish it, then run one more."""
        passes = 0
        while passes < 2:
            if self._core.vacuum()["finished"]:
                passes += 1

    def checkpoint(self) -> None:
        self._core.checkpoint()

    def check(self) -> dict[int, int]:
        """Verify every tree's structure; returns {tree: entry count}."""
        return self._core.check()

    def stats(self) -> dict[str, Any]:
        return self._core.stats()

    def close(self) -> None:
        self._core.close()
