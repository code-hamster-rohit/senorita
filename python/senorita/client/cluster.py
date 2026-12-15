"""Cluster: one Senorita instance, the top of the hierarchy."""

from __future__ import annotations

import os
import threading
import time
import warnings
import weakref
from collections.abc import Callable
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Self, TypeVar

from ..config import Config
from ..errors import (
    AlreadyExistsError,
    ConfigurationError,
    InvalidOperation,
    ValidationError,
    WriteConflict,
    shown,
)
from ..names import validate_database_name
from ..storage import MemoryEngine, Snapshot, StorageEngine, TreeId, WriteBatch
from . import _catalog
from .database import Database
from .encryption import (
    ClusterEncryption,
    Encryption,
    NoRecoveryKeyWarning,
    UnencryptedClusterWarning,
    resolve,
)
from .transaction import AutoCommit, Transaction, _backoff, _expired_message, _Gate

__all__ = ["CloudSyncWarning", "Cluster", "open_cluster"]

MEMORY_PATH = ":memory:"
DATA_FILE = "data.sdb"
CONFIG_FILE = "senorita.toml"
T = TypeVar("T")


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
        str(home / "My Drive"),  # Google Drive for desktop, mirrored files
        str(home / "iCloudDrive"),  # iCloud for Windows
        str(home / "Box"),  # Box Drive
    ]
    resolved = path.resolve()
    for candidate in candidates:
        if candidate and resolved.is_relative_to(Path(candidate).resolve()):
            return Path(candidate)
    return None


def _may_exist(name: str) -> bool:
    """Whether a file of this name may be in a directory before a cluster is
    created there: settings, a lock file, and the key file (or its copies) if
    a crash interrupted creating the cluster."""
    return name == CONFIG_FILE or name.partition(".")[0] in ("LOCK", "KEYS")


def open_cluster(
    path: str | os.PathLike[str] | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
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

    ``encryption`` is an :class:`~senorita.Encryption`, which opens an encrypted
    cluster and encrypts a new one, or a value of the setting of that name:
    ``"none"`` says that a new cluster need not be encrypted.
    """
    given = encryption if isinstance(encryption, Encryption) else None
    if given is None and encryption is not None:
        overrides["encryption"] = encryption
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
        if given is not None:
            raise ConfigurationError("a cluster in memory has no files to encrypt")
        return Cluster(MemoryEngine(), cfg)

    if cfg.engine == "memory":
        raise ConfigurationError("engine='memory' keeps nothing on disk; open it without a path")
    directory = Path(os.fspath(path))  # type: ignore[arg-type]
    key = resolve(cfg, given)
    new = not (directory / DATA_FILE).exists()
    if new:
        if not create:
            raise ConfigurationError(
                f"no Senorita cluster at {directory}; pass create=True to create one"
            )
        if directory.exists() and not (
            directory.is_dir() and all(_may_exist(p.name) for p in directory.iterdir())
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

    if new:
        if key is None and cfg.encryption == "auto":
            warnings.warn(
                f"the new cluster at {directory} is not encrypted: whoever gets its files can "
                "read them. Pass encryption=senorita.Encryption('keyring') to encrypt it, or "
                "encryption='none' if that is fine",
                UnencryptedClusterWarning,
                stacklevel=2,
            )
        if not directory.exists():
            directory.parent.mkdir(parents=True, exist_ok=True)
            # On Windows, 0o700 gives access to this account, the system and
            # administrators only. An existing directory keeps its permissions.
            directory.mkdir(0o700, exist_ok=True)
    cluster = Cluster(BTreeEngine(directory, create=create, config=cfg, encryption=key), cfg, key)
    if key is not None and key.key_provider == "keyring":
        try:
            if not cluster.encryption.status()["recovery_key"]:
                warnings.warn(
                    f"the cluster at {directory} opens only for this Windows account on this "
                    "machine. Without either, its data is lost. Call "
                    "cluster.encryption.create_recovery_key() once, and keep the key it returns "
                    "somewhere else",
                    NoRecoveryKeyWarning,
                    stacklevel=2,
                )
        except BaseException:  # the program turns warnings into errors
            cluster.close()
            raise
    return cluster


class Cluster:
    """A Senorita instance: owns the storage engine and the catalog.

    Thread-safe: share one ``Cluster`` between threads. Reads run on engine
    snapshots and never wait. Every write is a transaction: a single
    operation commits on its own, and ``transaction()`` groups several into
    one atomic unit with snapshot isolation.
    """

    def __init__(
        self, engine: StorageEngine, config: Config, encryption: Encryption | None = None
    ) -> None:
        self._engine = engine
        self._config = config
        self._encryption = ClusterEncryption(self, encryption)
        self._gate = _Gate()
        self._auto = AutoCommit(self)
        # Every snapshot handed out, with its lease: the maintenance thread
        # expires those open too long. Weak, so tracking keeps none alive.
        self._snapshots: weakref.WeakKeyDictionary[Snapshot, _Lease] = weakref.WeakKeyDictionary()
        self._snapshots_lock = threading.Lock()
        self._commits = 0  # commits since the cluster opened (approximate)
        self._vacuumed_at = 0  # self._commits when the last vacuum pass completed
        self._maintenance_error: str | None = None
        self._drop_unfinished_indexes()
        self._maintenance = _Maintenance(self)
        self._maintenance.start()

    # --- public API -------------------------------------------------------------

    @property
    def config(self) -> Config:
        return self._config

    @property
    def closed(self) -> bool:
        return self._engine.closed

    @property
    def encryption(self) -> ClusterEncryption:
        """Encryption at rest: its state, the recovery key and changing keys."""
        return self._encryption

    def database(self, name: str) -> Database:
        """A handle to a database. It is created on first write if it does not exist."""
        return Database(self, validate_database_name(name), self._auto)

    def __getitem__(self, name: str) -> Database:
        return self.database(name)

    def list_databases(self) -> list[str]:
        with self._snapshot() as snapshot:
            return _catalog.list_dbs(snapshot)

    def create_database(self, name: str, *, exist_ok: bool = False) -> Database:
        db = self.database(name)

        def op(view: Snapshot, batch: WriteBatch) -> None:
            if _catalog.get_db(view, name) is not None:
                if exist_ok:
                    return
                raise AlreadyExistsError(f"database {shown(name)} already exists")
            _catalog.put_db(batch, name)

        self._auto.write(op)
        return db

    def drop_database(self, name: str) -> bool:
        """Drop a database and all its collections. Returns False if it did not exist."""
        validate_database_name(name)
        return self._auto.write(lambda view, batch: _catalog.drop_db(view, batch, name))

    def transaction(self) -> Transaction:
        """Begin a transaction, with snapshot isolation (readme 8.6).

        ``with cluster.transaction() as txn:`` commits when the block ends and
        rolls back if it raises. Its reads see the database as it was when it
        began, plus its own writes. Commit raises ``WriteConflict`` if another
        transaction wrote the same records first: ``run_transaction()``
        retries that for you.
        """
        self._check_open()
        return Transaction(self)

    def run_transaction(
        self, fn: Callable[..., T], /, *args: Any, max_retries: int = 5, **kwargs: Any
    ) -> T:
        """Run ``fn(txn, *args, **kwargs)`` in a transaction and commit it.

        On ``WriteConflict`` the whole function runs again, in a new
        transaction, at most ``max_retries`` more times (with a jittered
        backoff); then the conflict is raised. Any other exception rolls back
        and propagates at once.
        """
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValidationError("max_retries must be a non-negative int")
        attempt = 0
        while True:
            try:
                with self.transaction() as txn:
                    return fn(txn, *args, **kwargs)
            except WriteConflict:
                if attempt >= max_retries:
                    raise
            attempt += 1
            _backoff(attempt)

    def stats(self) -> dict[str, Any]:
        with self._snapshot() as snapshot:
            databases = _catalog.list_dbs(snapshot)
            collections = records = 0
            for db in databases:
                for meta in _catalog.list_colls(snapshot, db):
                    collections += 1
                    records += snapshot.count(meta["tree"])
        open_snapshots = self._open_snapshots()
        now = time.monotonic()
        return {
            "engine": self._engine.name,
            "databases": len(databases),
            "collections": collections,
            "records": records,
            # Snapshots still open (transactions, cursors not yet finished) and
            # the age of the oldest: old ones keep vacuum from reclaiming space.
            "open_snapshots": len(open_snapshots),
            "oldest_snapshot_age": max(
                (now - lease.taken for _, lease in open_snapshots), default=None
            ),
            "maintenance_error": self._maintenance_error,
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
        self._maintenance.stop()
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

        def op(view: Snapshot, batch: WriteBatch) -> None:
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

        self._auto.write(op)

    def _check_open(self) -> None:
        if self._engine.closed:
            raise InvalidOperation("cluster is closed")

    def _snapshot(self, kind: LeaseKind = "operation") -> Snapshot:
        """A snapshot of the newest state, for one ``kind`` of use (see
        ``_Lease``). Release it when done (``with``)."""
        self._check_open()
        snapshot = self._engine.snapshot()
        with self._snapshots_lock:
            self._snapshots[snapshot] = _Lease(kind)
        return snapshot

    def _cursor_lease(self, snapshot: Snapshot) -> _Lease:
        """Hand ``snapshot`` (from ``_snapshot()``) to a cursor: from now on it
        expires once the cursor goes unread for ``cursor_idle_timeout``."""
        with self._snapshots_lock:
            lease = self._snapshots[snapshot]
        lease.kind = "cursor"
        return lease

    def _open_snapshots(self) -> list[tuple[Snapshot, _Lease]]:
        with self._snapshots_lock:
            items = list(self._snapshots.items())
        return [(s, lease) for s, lease in items if not s.released]

    def _maintain(self) -> None:
        """One round of upkeep (the maintenance thread calls it): expire the
        snapshots that stayed open too long (see ``_Lease``), then vacuum a
        little if there were commits since the last complete pass, and go on
        with a change of the data key that was interrupted."""
        now = time.monotonic()
        for snapshot, lease in self._open_snapshots():
            message = lease.tick(now, self._config)
            if message is not None:
                lease.expired = message
                snapshot.expire(message)
        if self._commits != self._vacuumed_at:
            commits = self._commits
            if self._engine.vacuum_step(_VACUUM_BUDGET):
                self._vacuumed_at = commits
        self._encryption._go_on(_REENCRYPT_SECONDS)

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


#: Versions one vacuum step looks at; the maintenance thread runs one step per round.
_VACUUM_BUDGET = 10_000
#: Seconds between maintenance rounds.
_MAINTENANCE_INTERVAL = 0.5
#: Seconds one round may spend on a change of the data key.
_REENCRYPT_SECONDS = 0.25

LeaseKind = Literal["operation", "cursor", "transaction"]


class _Lease:
    """How long a snapshot the cluster handed out may stay open, by ``kind``:

    * ``operation``: a single call's. It ends with the call, so it never expires.
    * ``transaction``: expires ``max_txn_duration`` after it was taken.
    * ``cursor``: expires once the cursor goes unread for
      ``cursor_idle_timeout``. Each ``next()`` sets ``read``, and every
      maintenance round turns that into ``used``, the time of the round:
      setting a flag costs a cursor less per record than reading the clock,
      and the timeout needs no finer precision than one round.

    ``expired`` is the error message once the snapshot has expired.
    """

    __slots__ = ("expired", "kind", "read", "taken", "used")

    def __init__(self, kind: LeaseKind) -> None:
        self.kind = kind
        self.taken = self.used = time.monotonic()
        self.read = False
        self.expired: str | None = None

    def tick(self, now: float, config: Config) -> str | None:
        """One maintenance round at time ``now``: the error message if the
        snapshot must expire now, else ``None``."""
        if self.kind == "transaction":
            if now - self.taken > config.max_txn_duration:
                return _expired_message(config.max_txn_duration)
        elif self.kind == "cursor":
            if self.read:
                self.read = False
                self.used = now
            elif now - self.used > config.cursor_idle_timeout:
                return (
                    "the cursor expired: it went unread for longer than cursor_idle_timeout "
                    f"({config.cursor_idle_timeout:g}s), so it no longer keeps the versions it "
                    "reads; run the query again"
                )
        return None


class _Maintenance(threading.Thread):
    """Background upkeep of one cluster: expires old snapshots and vacuums.

    Holds the cluster weakly, so an unclosed cluster can still be garbage
    collected (the thread then ends); ``Cluster.close()`` stops it.
    """

    def __init__(self, cluster: Cluster) -> None:
        super().__init__(name="senorita-maintenance", daemon=True)
        self._cluster = weakref.ref(cluster)
        self._stopping = threading.Event()

    def run(self) -> None:
        while not self._stopping.wait(_MAINTENANCE_INTERVAL):
            cluster = self._cluster()
            if cluster is None or cluster.closed:
                return
            try:
                cluster._maintain()
            except InvalidOperation:
                return  # closed meanwhile
            except Exception as exc:  # keep running; stats() reports it
                cluster._maintenance_error = f"{type(exc).__name__}: {exc}"
            del cluster

    def stop(self) -> None:
        self._stopping.set()
        if self.is_alive() and threading.current_thread() is not self:
            self.join()
