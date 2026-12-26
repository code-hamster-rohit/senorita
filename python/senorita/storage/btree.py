"""The durable ``btree`` engine (Rust core, ``senorita._core.BTreeEngine``).

Layout of a cluster directory::

    <dir>/data.sdb     pages
    <dir>/wal/*.wal    write-ahead log
    <dir>/LOCK         held (OS lock) while a process has the cluster open
    <dir>/KEYS         the keys of an encrypted cluster, themselves encrypted
                       (and a second copy, KEYS.bak)

The engine keeps versions of every key (MVCC). A snapshot registers its
timestamp with the engine, and every read through it sees the database as of
that timestamp. Every commit is one durable, atomic WAL transaction.

Queries stream: the planner reads a snapshot in growing chunks, and stops
as soon as it has what it needs. ``select`` looks for the records of a query
where they lie, and copies only those; ``get_many`` batches point reads. All
stop at a size, so big records do not fill the memory, and long reads run in
parts, because commits wait while the engine reads.
"""

from __future__ import annotations

import os
import socket
from collections.abc import Callable, Iterator
from pathlib import Path
from threading import get_ident
from time import perf_counter
from typing import TYPE_CHECKING, Any, Self

from .. import _core
from .._config import Config
from ..errors import InvalidOperation, TransactionExpired
from .base import (
    AT_ONCE,
    AT_ONCE_ENTRIES,
    CHUNK_BYTES,
    COUNT_SLICE,
    DOCUMENTS_BYTES,
    CheckMany,
    CreateTree,
    Delete,
    Documents,
    DropTree,
    Entry,
    NotAtOnce,
    Put,
    PutMany,
    Selected,
    TreeId,
    WriteBatch,
)

if TYPE_CHECKING:
    from .._client.encryption import Encryption
    from .._core import Decoder, Matcher

__all__ = ["BTreeEngine"]

_PUT, _DELETE, _DROP, _CHECK, _CREATE, _PUT_MANY, _CHECK_MANY = range(7)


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
    ) -> Iterator[Entry]:
        return iter(self._live().scan(tree, lo, hi, reverse, limit, self.ts))

    def chunk(
        self,
        tree: TreeId,
        lo: bytes | None = None,
        hi: bytes | None = None,
        *,
        reverse: bool = False,
        limit: int,
    ) -> tuple[list[Entry], bytes | None]:
        return self._live().chunk(tree, lo, hi, reverse, limit, CHUNK_BYTES, self.ts)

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
        into: _core.Grouper | _core.Sorter | None = None,
    ) -> Selected:
        select = self._live().select
        ts = self.ts
        return select(
            tree, lo, hi, reverse, limit, CHUNK_BYTES, looks, matcher, docs, records, ts, into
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
        documents = self._live().documents
        most, ts = DOCUMENTS_BYTES, self.ts
        return documents(tree, lo, hi, reverse, limit, most, looks, matcher, records, ts, decoder)

    def count(
        self,
        tree: TreeId,
        check: Callable[[], None] | None = None,
        *,
        lo: bytes | None = None,
        hi: bytes | None = None,
        most: int | None = None,
    ) -> int:
        total = 0
        while most is None or total < most:
            looks = COUNT_SLICE if most is None else min(COUNT_SLICE, most - total)
            count, lo = self._live().count_from(tree, lo, looks, self.ts, hi)
            total += count
            if lo is None:
                break
            if check is not None:
                check()
        return total

    def get_many(self, tree: TreeId, keys: list[bytes]) -> list[bytes | None]:
        return self._live().get_many(tree, keys, self.ts, CHUNK_BYTES)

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


class _ForLoop(_Snapshot):
    """One that the thread of an event loop asked for (see ``StorageEngine.snapshot``)."""

    __slots__ = ("_quick", "_thread", "_until")

    def __init__(self, core: _core.BTreeEngine, quick: _core.BTreeEngine) -> None:
        super().__init__(core)
        self._quick = quick
        self._thread = get_ident()
        self._until = perf_counter() + AT_ONCE

    @property
    def at_once(self) -> bool:
        return get_ident() == self._thread

    def _live(self) -> _core.BTreeEngine:
        core = super()._live()
        if get_ident() != self._thread:
            return core
        if perf_counter() > self._until:
            raise NotAtOnce
        return self._quick

    def count(
        self,
        tree: TreeId,
        check: Callable[[], None] | None = None,
        *,
        lo: bytes | None = None,
        hi: bytes | None = None,
        most: int | None = None,
    ) -> int:
        if not self.at_once:
            return super().count(tree, check, lo=lo, hi=hi, most=most)
        looks = AT_ONCE_ENTRIES if most is None else min(AT_ONCE_ENTRIES, most)
        count, rest = self._live().count_from(tree, lo, looks, self.ts, hi)
        if rest is not None and count != most:
            raise NotAtOnce
        return count


class BTreeEngine:
    name = "btree"

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        create: bool,
        config: Config,
        encryption: Encryption | None = None,
    ) -> None:
        # Files are opened later, too, and the working directory may be another then.
        self.path = Path(path).absolute()
        # A commit keeps every page it writes in the cache, and the pages hold
        # at least what the batch writes. Twice, because an index entry that
        # moves between two records of one batch is written twice.
        self.max_batch_bytes: int | None = 2 * config.cache_size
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
            encryption=None if encryption is None else encryption._raw(),
            # The end of the log before a crash must reach the archive.
            keep_log=config.wal_archive is not None,
        )
        self._quick = self._core.at_once()

    @property
    def core(self) -> _core.BTreeEngine:
        """The engine itself, for what only clusters on disk have."""
        return self._core

    @property
    def closed(self) -> bool:
        return self._core.closed

    def snapshot(self, at_once: bool = False) -> _Snapshot:
        if self._core.closed:
            raise InvalidOperation("storage engine is closed")
        return _ForLoop(self._core, self._quick) if at_once else _Snapshot(self._core)

    def commit(self, batch: WriteBatch, read_ts: int | None, *, sync: bool | None = None) -> int:
        """Commit ``batch``; ``sync`` as in the storage protocol (``None``:
        the cluster's ``durability``)."""
        ops: list[_core.Op] = []
        for op in batch.ops:
            if isinstance(op, Put):
                ops.append((_PUT, op.tree, op.key, op.value))
            elif isinstance(op, PutMany):
                ops.append((_PUT_MANY, op.tree, op.keys, op.values))
            elif isinstance(op, Delete):
                ops.append((_DELETE, op.tree, op.key, None))
            elif isinstance(op, DropTree):
                ops.append((_DROP, op.tree, None, None))
            elif isinstance(op, CreateTree):
                ops.append((_CREATE, op.tree, None, None))
            elif isinstance(op, CheckMany):
                ops.append((_CHECK_MANY, op.tree, op.keys, None))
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
