"""The durable ``btree`` engine (Rust core, ``senorita._core.BTreeEngine``).

Layout of a cluster directory::

    <dir>/data.sdb     pages
    <dir>/wal/*.wal    write-ahead log
    <dir>/LOCK         held (OS lock) while a process has the cluster open

Every ``apply`` is one durable, atomic WAL transaction. Reads never see a
half-applied batch.

The engine keeps versions of every key (MVCC, M3), but this module still
offers the M1/M2 semantics until the storage interface moves to snapshots and
``commit`` (M3 step 2): ``scan`` copies its whole range in one consistent read,
so a cursor never sees writes made after it started, at the cost of memory for
large scans. ``get`` and ``count`` read the latest committed state.
"""

from __future__ import annotations

import os
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from .. import _core
from ..config import Config
from .base import Delete, Put, TreeId, WriteBatch

__all__ = ["BTreeEngine"]

_PUT, _DELETE, _DROP = 0, 1, 2


class _View:
    """Read access for ``snapshot()`` and ``writer_view()``.

    ``streaming = False``: the engine has no snapshots yet (MVCC is M3), so a
    query must read its whole range in one call to stay consistent. The
    planner then uses ``get_many`` and ``index_fetch``, which each read under
    one engine lock.
    """

    __slots__ = ("_core",)
    streaming = False

    def __init__(self, core: _core.BTreeEngine) -> None:
        self._core = core

    def get(self, tree: TreeId, key: bytes) -> bytes | None:
        return self._core.get(tree, key)

    def scan(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, bytes]]:
        return iter(self._core.scan(tree, lo, hi, reverse, limit))

    def count(self, tree: TreeId) -> int:
        return self._core.count(tree)

    def get_many(self, tree: TreeId, keys: list[bytes]) -> list[bytes | None]:
        return self._core.get_many(tree, keys)

    def index_fetch(
        self,
        index: TreeId,
        primary: TreeId,
        ranges: list[tuple[bytes | None, bytes | None]],
        reverse: bool,
        dedupe: bool,
        limit: int | None = None,
    ) -> tuple[list[tuple[bytes, bytes]], int]:
        return self._core.index_fetch(index, primary, ranges, reverse, dedupe, limit)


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

    def snapshot(self) -> _View:
        return self._view()

    def writer_view(self) -> _View:
        return self._view()

    def _view(self) -> _View:
        if self._core.closed:
            from ..errors import InvalidOperation

            raise InvalidOperation("storage engine is closed")
        return _View(self._core)

    def apply(self, batch: WriteBatch, *, sync: bool = True) -> int:
        ops: list[tuple[int, int, bytes | None, bytes | None]] = []
        for op in batch:
            if isinstance(op, Put):
                ops.append((_PUT, op.tree, op.key, op.value))
            elif isinstance(op, Delete):
                ops.append((_DELETE, op.tree, op.key, None))
            else:
                ops.append((_DROP, op.tree, None, None))
        # Blind commit: the cluster write lock serialises writers until M3 step 3.
        return self._core.commit(ops, None)

    def checkpoint(self) -> None:
        self._core.checkpoint()

    def check(self) -> dict[int, int]:
        """Verify every tree's structure; returns {tree: entry count}."""
        return self._core.check()

    def stats(self) -> dict[str, Any]:
        return self._core.stats()

    def close(self) -> None:
        self._core.close()
