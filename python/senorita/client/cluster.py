"""Cluster: one Senorita instance, the top of the hierarchy."""

from __future__ import annotations

import os
import threading
from types import TracebackType
from typing import Any, Self

from ..config import Config
from ..errors import AlreadyExistsError, ConfigurationError, InvalidOperation
from ..names import validate_database_name
from ..storage import MemoryEngine, Snapshot, StorageEngine, TreeId, WriteBatch
from . import _catalog
from .database import Database

__all__ = ["Cluster", "open_cluster"]

MEMORY_PATH = ":memory:"


def open_cluster(
    path: str | os.PathLike[str] | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    **overrides: Any,
) -> Cluster:
    """Open a cluster.

    In M0 only the in-memory engine exists: call ``senorita.open()`` or
    ``senorita.open(":memory:")``. Opening a directory needs the durable btree
    engine (milestone M1) and raises ``ConfigurationError`` until then, rather
    than silently keeping your data in memory.

    Configuration: ``config`` if given, otherwise environment variables
    (``SENORITA_<SECTION>__<KEY>``) and defaults; keyword overrides win.
    """
    if path is not None and os.fspath(path) != MEMORY_PATH:
        raise ConfigurationError(
            "durable on-disk clusters arrive in milestone M1 (btree engine); for now use "
            "senorita.open() or senorita.open(':memory:') for an in-memory cluster"
        )
    del create  # meaningful once clusters live on disk
    cfg = config.with_overrides(**overrides) if config else Config.load(env=os.environ, **overrides)
    return Cluster(MemoryEngine(), cfg)


class Cluster:
    """A Senorita instance: owns the storage engine, the catalog and the write lock.

    Thread-safe: share one ``Cluster`` between threads. Writes are serialised by
    one lock (M0 has a single writer; concurrent MVCC transactions arrive in M3).
    Reads run without the lock on snapshots.
    """

    def __init__(self, engine: StorageEngine, config: Config) -> None:
        self._engine = engine
        self._config = config
        self._write_lock = threading.RLock()

    # --- public API -------------------------------------------------------------

    @property
    def config(self) -> Config:
        return self._config

    @property
    def closed(self) -> bool:
        return self._engine.closed

    def database(self, name: str) -> Database:
        """A handle to a database. It is created on first write if it does not exist."""
        return Database(self, validate_database_name(name))

    def __getitem__(self, name: str) -> Database:
        return self.database(name)

    def list_databases(self) -> list[str]:
        return _catalog.list_dbs(self._snapshot())

    def create_database(self, name: str, *, exist_ok: bool = False) -> Database:
        db = self.database(name)
        with self._write_lock:
            view = self._writer_view()
            if _catalog.get_db(view, name) is not None:
                if exist_ok:
                    return db
                raise AlreadyExistsError(f"database {name!r} already exists")
            batch = WriteBatch()
            _catalog.put_db(batch, name)
            self._apply(batch)
        return db

    def drop_database(self, name: str) -> bool:
        """Drop a database and all its collections. Returns False if it did not exist."""
        validate_database_name(name)
        with self._write_lock:
            view = self._writer_view()
            if _catalog.get_db(view, name) is None:
                return False
            batch = WriteBatch()
            for meta in _catalog.list_colls(view, name):
                batch.drop_tree(meta["tree"])
                _catalog.delete_coll(batch, name, meta["name"])
            _catalog.delete_db(batch, name)
            self._apply(batch)
            return True

    def stats(self) -> dict[str, Any]:
        snapshot = self._snapshot()
        databases = _catalog.list_dbs(snapshot)
        collections = records = 0
        for db in databases:
            for meta in _catalog.list_colls(snapshot, db):
                collections += 1
                records += snapshot.count(meta["tree"])
        return {
            "engine": self._engine.name,
            "databases": len(databases),
            "collections": collections,
            "records": records,
        }

    def close(self) -> None:
        """Close the cluster. Idempotent. Later calls raise ``InvalidOperation``."""
        with self._write_lock:
            if not self._engine.closed:
                self._engine.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def __repr__(self) -> str:
        state = "closed" if self.closed else "open"
        return f"<Cluster engine={self._engine.name} {state}>"

    # --- internals used by Database, Collection and Cursor ------------------------

    def _check_open(self) -> None:
        if self._engine.closed:
            raise InvalidOperation("cluster is closed")

    def _snapshot(self) -> Snapshot:
        self._check_open()
        return self._engine.snapshot()

    def _writer_view(self) -> Snapshot:
        """Newest state; call only while holding ``_write_lock``."""
        self._check_open()
        return self._engine.writer_view()

    def _apply(self, batch: WriteBatch) -> None:
        if len(batch):
            self._engine.apply(batch)

    def _ensure_collection(self, view: Snapshot, batch: WriteBatch, db: str, coll: str) -> TreeId:
        """Tree of ``db.coll``; adds catalog entries to ``batch`` when it does not exist yet."""
        meta = _catalog.get_coll(view, db, coll)
        if meta is not None:
            return int(meta["tree"])
        if _catalog.get_db(view, db) is None:
            _catalog.put_db(batch, db)
        tree = _catalog.allocate_tree(view, batch)
        _catalog.put_coll(batch, db, coll, _catalog.new_collection_meta(tree))
        return tree
