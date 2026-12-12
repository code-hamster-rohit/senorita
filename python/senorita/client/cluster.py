"""Cluster: one Senorita instance, the top of the hierarchy."""

from __future__ import annotations

import os
import threading
import warnings
from pathlib import Path
from types import TracebackType
from typing import Any, Self

from ..config import Config
from ..errors import AlreadyExistsError, ConfigurationError, InvalidOperation
from ..names import validate_database_name
from ..storage import MemoryEngine, Snapshot, StorageEngine, TreeId, WriteBatch
from . import _catalog
from .database import Database

__all__ = ["CloudSyncWarning", "Cluster", "open_cluster"]

MEMORY_PATH = ":memory:"
DATA_FILE = "data.sdb"
CONFIG_FILE = "senorita.toml"


class CloudSyncWarning(UserWarning):
    """The cluster directory is inside a folder that a cloud service syncs."""


def _cloud_sync_root(path: Path) -> Path | None:
    """The cloud-synced folder that contains ``path``, if any (readme 10.4)."""
    candidates = [
        os.environ.get(var) for var in ("OneDrive", "OneDriveConsumer", "OneDriveCommercial")
    ]
    home = Path.home()
    candidates += [
        str(home / "Dropbox"),
        str(home / "Google Drive"),
        str(home / "Library" / "Mobile Documents"),  # iCloud Drive
        str(home / "Library" / "CloudStorage"),  # macOS File Provider clouds
    ]
    resolved = path.resolve()
    for candidate in candidates:
        if candidate and resolved.is_relative_to(Path(candidate).resolve()):
            return Path(candidate)
    return None


def open_cluster(
    path: str | os.PathLike[str] | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    **overrides: Any,
) -> Cluster:
    """Open a cluster.

    * ``senorita.open()`` or ``senorita.open(":memory:")``: in memory, nothing
      is saved.
    * ``senorita.open("./data")``: the durable ``btree`` engine. With
      ``create=True`` a missing cluster is created; an existing one is opened.

    Configuration: ``config`` if given, otherwise ``<path>/senorita.toml`` (if
    present), environment variables (``SENORITA_<SECTION>__<KEY>``) and
    defaults; keyword overrides win.
    """
    in_memory = path is None or os.fspath(path) == MEMORY_PATH
    if config is not None:
        cfg = config.with_overrides(**overrides)
    else:
        toml = None if in_memory else Path(os.fspath(path)) / CONFIG_FILE  # type: ignore[arg-type]
        cfg = Config.load(
            toml if toml is not None and toml.is_file() else None,
            env=os.environ,
            **overrides,
        )

    if in_memory:
        if cfg.engine == "btree":
            raise ConfigurationError("the btree engine needs a directory: senorita.open('./data')")
        return Cluster(MemoryEngine(), cfg)

    if cfg.engine == "memory":
        raise ConfigurationError("engine='memory' keeps nothing on disk; open it without a path")
    directory = Path(os.fspath(path))  # type: ignore[arg-type]
    if not (directory / DATA_FILE).exists():
        if not create:
            raise ConfigurationError(
                f"no Senorita cluster at {directory}; pass create=True to create one"
            )
        if directory.exists() and (
            not directory.is_dir()
            or any(p.name not in (CONFIG_FILE, "LOCK", "LOCK.owner") for p in directory.iterdir())
        ):
            raise ConfigurationError(
                f"{directory} already exists and is not an empty directory or a Senorita "
                "cluster; choose an empty or new directory"
            )
    cloud = _cloud_sync_root(directory)
    if cloud is not None:
        warnings.warn(
            f"{directory} is inside {cloud}, which a cloud service syncs. Syncing a live "
            "database can corrupt it; keep clusters in a local folder and use backups to "
            "copy them to synced folders.",
            CloudSyncWarning,
            stacklevel=2,
        )
    from ..storage.btree import BTreeEngine

    return Cluster(BTreeEngine(directory, create=create, config=cfg), cfg)


class Cluster:
    """A Senorita instance: owns the storage engine, the catalog and the write lock.

    Thread-safe: share one ``Cluster`` between threads. Reads run on engine
    snapshots, without any lock. Writes are still serialised by one lock; M3
    step 3 replaces it with optimistic transactions.
    """

    def __init__(self, engine: StorageEngine, config: Config) -> None:
        self._engine = engine
        self._config = config
        self._write_lock = threading.RLock()
        self._drop_unfinished_indexes()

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
        with self._snapshot() as snapshot:
            return _catalog.list_dbs(snapshot)

    def create_database(self, name: str, *, exist_ok: bool = False) -> Database:
        db = self.database(name)
        with self._writing() as view:
            if _catalog.get_db(view, name) is not None:
                if exist_ok:
                    return db
                raise AlreadyExistsError(f"database {name!r} already exists")
            batch = WriteBatch()
            _catalog.put_db(batch, name)
            self._commit(batch, view)
        return db

    def drop_database(self, name: str) -> bool:
        """Drop a database and all its collections. Returns False if it did not exist."""
        validate_database_name(name)
        with self._writing() as view:
            if _catalog.get_db(view, name) is None:
                return False
            batch = WriteBatch()
            for meta in _catalog.list_colls(view, name):
                batch.drop_tree(meta["tree"])
                for index in meta.get("indexes", []):
                    batch.drop_tree(index["tree"])
                _catalog.delete_coll(batch, name, meta["name"])
            _catalog.delete_db(batch, name)
            self._commit(batch, view)
            return True

    def stats(self) -> dict[str, Any]:
        with self._snapshot() as snapshot:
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

    def check(self) -> dict[str, Any]:
        """Verify storage integrity and return a summary.

        With the ``btree`` engine this checks the structure of every tree (key
        order, page links, overflow chains) and raises ``CorruptionError`` on
        any problem.
        """
        self._check_open()
        engine_check = getattr(self._engine, "check", None)
        trees = engine_check() if engine_check is not None else {}
        return {"engine": self._engine.name, "ok": True, "trees": len(trees)}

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

    def _drop_unfinished_indexes(self) -> None:
        """Remove indexes whose build was interrupted (crash or kill)."""
        with self._writing() as view:
            batch = WriteBatch()
            for db in _catalog.list_dbs(view):
                for meta in _catalog.list_colls(view, db):
                    indexes = meta.get("indexes", [])
                    unfinished = [i for i in indexes if i.get("state", "ready") != "ready"]
                    if not unfinished:
                        continue
                    for index in unfinished:
                        batch.drop_tree(index["tree"])
                    kept = [i for i in indexes if i.get("state", "ready") == "ready"]
                    _catalog.put_coll(batch, db, meta["name"], {**meta, "indexes": kept})
            self._commit(batch, view)

    def _check_open(self) -> None:
        if self._engine.closed:
            raise InvalidOperation("cluster is closed")

    def _snapshot(self) -> Snapshot:
        """A snapshot of the newest state. Release it when done (``with``)."""
        self._check_open()
        return self._engine.snapshot()

    def _writing(self) -> _Writing:
        """Hold the write lock, and a snapshot of the newest state to build a batch from.

        The lock serialises writers until M3 step 3, so a batch built from this
        snapshot cannot conflict. It is still committed with the snapshot's
        timestamp (``_commit``), so the engine checks it all the same.
        """
        return _Writing(self)

    def _commit(self, batch: WriteBatch, view: Snapshot) -> None:
        """Commit ``batch``, built from ``view``, unless it is empty."""
        if len(batch):
            self._engine.commit(batch, view.ts)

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


class _Writing:
    """``with cluster._writing() as view``: the write lock, plus a snapshot.

    A class rather than a ``@contextmanager`` generator: every write uses it,
    and this is several times cheaper.
    """

    __slots__ = ("_cluster", "_view")

    def __init__(self, cluster: Cluster) -> None:
        self._cluster = cluster

    def __enter__(self) -> Snapshot:
        lock = self._cluster._write_lock
        lock.acquire()
        try:
            self._view = self._cluster._snapshot()
        except BaseException:
            lock.release()
            raise
        return self._view

    def __exit__(self, *exc: object) -> None:
        try:
            self._view.release()
        finally:
            self._cluster._write_lock.release()
