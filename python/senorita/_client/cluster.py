"""Cluster: one Senorita instance, the top of the hierarchy."""

from __future__ import annotations

import contextlib
import logging
import math
import os
import threading
import time
import warnings
import weakref
from collections.abc import Callable
from pathlib import Path
from time import perf_counter_ns
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, TypeVar

from .. import _logs as logs
from .._config import PACKAGE, Config
from .._names import validate_database_name
from ..errors import (
    AlreadyExistsError,
    ClusterLockedError,
    ConfigurationError,
    CorruptionError,
    InvalidOperation,
    SenoritaError,
    StorageError,
    ValidationError,
    WriteConflict,
    shown,
)
from ..storage import MemoryEngine, Snapshot, StorageEngine, TreeId, WriteBatch
from . import _catalog, integrity
from . import backup as _backup
from ._functions import done
from ._health import Health
from ._maintenance import Lease, LeaseKind, Maintenance, archive
from ._metrics import Metrics, prometheus
from ._plans import Plans
from ._schedule import Schedule
from ._setup import CONFIG_FILE, MEMORY_PATH, Setup
from ._texts import Known
from .backup import BackupInfo
from .compaction import Compacting, CompactReport
from .database import Database
from .doctor import Finding, examine
from .encryption import (
    PAUSE,
    ClusterEncryption,
    Encryption,
    NoRecoveryKeyWarning,
    UnencryptedClusterWarning,
    resolve,
)
from .integrity import RepairReport
from .transaction import (
    FUNCTION_ALONE,
    OPTIMISTIC_ATTEMPTS,
    AtOnce,
    AutoCommit,
    Transaction,
    _backoff,
    _Gate,
)

if TYPE_CHECKING:
    from .._core import BTreeEngine as Core
    from ._functions import Rules

__all__ = ["CloudSyncWarning", "Cluster", "open_cluster"]

DATA_FILE = "data.sdb"
NEW_DATA_FILE = "data.sdb.new"  # until the cluster is complete
T = TypeVar("T")


class CloudSyncWarning(UserWarning):
    """The cluster is in a folder that a cloud service syncs. Syncing a live database
    can corrupt it."""


def _cloud_sync_root(path: Path) -> Path | None:
    """The cloud-synced folder that contains ``path``, if any (plan 10.4)."""
    candidates = [
        os.environ.get(var) for var in ("OneDrive", "OneDriveConsumer", "OneDriveCommercial")
    ]
    with contextlib.suppress(RuntimeError):  # a service may run without a home folder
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


def _may_become_a_cluster(directory: Path) -> bool:
    """Whether a cluster may be created there: if it is missing or empty, or
    holds only settings, a lock file, and what a crash left of an attempt to
    create one."""
    if not directory.exists():
        return True
    if not directory.is_dir():
        return False
    names = {path.name for path in directory.iterdir()}
    known = {CONFIG_FILE}
    if NEW_DATA_FILE in names:
        known |= {NEW_DATA_FILE, "wal"}  # a log alone may be all that is left of a cluster
    return all(name in known or name.partition(".")[0] in ("LOCK", "KEYS") for name in names)


def check_not_half_gone(directory: Path) -> None:
    """Raise if ``directory``, which has no data file, has the log of a cluster."""
    if not (directory / NEW_DATA_FILE).exists() and any((directory / "wal").glob("*.wal")):
        raise CorruptionError(
            f"the data file of the cluster in {directory} is missing, and only its log is there. "
            f"Put {DATA_FILE} back, restore a backup with senorita.restore(), or bring what the "
            "log still has into a new cluster with senorita.salvage()"
        )


#: Seconds to wait for another program that has the folder open. If it was stopped a
#: moment ago, as a server that starts again, Windows may not be through with it.
_PATIENCE = 1.0


def _once_free[R](directory: Path, opening: Callable[[], R]) -> R:
    """What ``opening`` gives, once no other program has ``directory`` open."""
    end = time.monotonic() + _PATIENCE
    while True:
        try:
            return opening()
        except ClusterLockedError:
            owner = _owner(directory)
        if owner.startswith(f"pid {os.getpid()} "):
            raise ClusterLockedError(
                f"this program has {directory} open already. Open it once and share it: all "
                "modules and threads can use the same database, as they do with: from senorita "
                "import db"
            )
        if time.monotonic() > end:
            raise ClusterLockedError(
                f"another program has {directory} open{f' ({owner})' if owner else ''}, and only "
                "one at a time can. (A server with several worker processes is several programs, "
                "and so is one that reloads itself.)"
            )
        time.sleep(0.02)


def _owner(directory: Path) -> str:
    """Who has ``directory`` open, if that is known."""
    try:
        return (directory / "LOCK.owner").read_text("utf-8").strip()
    except OSError, ValueError:
        return ""


def open_cluster(
    path: str | os.PathLike[str] | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **overrides: Any,
) -> Cluster:
    """Open a cluster: a folder with any number of databases, where
    ``senorita.open()`` gives just one.

    * ``senorita.open_cluster()`` or ``senorita.open_cluster(":memory:")``: in
      memory, nothing is saved.
    * ``senorita.open_cluster("./data")``: the durable ``btree`` engine. With
      ``create=True`` a missing cluster is created; an existing one is opened.

    Configuration: ``config`` if given, otherwise ``<path>/senorita.toml`` (if
    present), environment variables (``SENORITA_<SECTION>__<KEY>``) and
    defaults; keyword overrides win. (What a setup file says about collections
    is for ``senorita.open()`` and ``senorita.db``.)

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
            raise ConfigurationError("the btree engine needs a folder, such as './data'")
        if given is not None:
            raise ConfigurationError("a cluster in memory has no files to encrypt")
        return Cluster(MemoryEngine(), cfg)

    if cfg.engine == "memory":
        raise ConfigurationError("engine='memory' keeps nothing on disk; open it without a path")
    # Absolute from here on: the program may change its working directory.
    directory = Path(os.fspath(path)).absolute()  # type: ignore[arg-type]
    folders = {name: getattr(cfg, name) for name in ("wal_archive", "backup_folder")}
    folders = {name: str(Path(at).absolute()) for name, at in folders.items() if at is not None}
    cfg = cfg.with_overrides(**folders)
    key = resolve(cfg, given)
    if any((directory / name).exists() for name in (_backup.MANIFEST, _backup.INCOMPLETE)):
        raise ConfigurationError(
            f"{directory} is a backup: opening it would change it. Make a cluster of it with "
            "senorita.restore()"
        )
    for name, folder in folders.items():
        if Path(folder).resolve().is_relative_to(directory.resolve()):
            raise ConfigurationError(f"{name} must not be inside the cluster's own folder")
    new = not (directory / DATA_FILE).exists()
    if new:
        check_not_half_gone(directory)
        if not create:
            raise ConfigurationError(
                f"no Senorita cluster at {directory}; pass create=True to create one"
            )
        if not _may_become_a_cluster(directory):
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
            skip_file_prefixes=PACKAGE,
        )
    from ..storage.btree import BTreeEngine

    if new:
        if key is None and cfg.encryption == "auto":
            warnings.warn(
                f"the new folder {directory} is not encrypted: whoever gets its files can read "
                'them. If that is fine, write encryption = "none" under [security] in '
                'senorita.toml, or pass encryption="none". To have it encrypted for this Windows '
                'account, delete the new folder, and write key_provider = "keyring" there, or '
                'pass encryption=senorita.Encryption("keyring")',
                UnencryptedClusterWarning,
                skip_file_prefixes=PACKAGE,
            )
        if not directory.exists():
            directory.parent.mkdir(parents=True, exist_ok=True)
            # On Windows, 0o700 gives access to this account, the system and
            # administrators only. An existing directory keeps its permissions.
            directory.mkdir(0o700, exist_ok=True)
    try:
        engine = _once_free(
            directory,
            lambda: BTreeEngine(directory, create=create, config=cfg, encryption=key),
        )
        cluster = Cluster(engine, cfg, key)
    except CorruptionError as exc:
        exc.add_note(
            "Restore a backup with senorita.restore(), or bring what can still be read into a "
            "new cluster with senorita.salvage()"
        )
        raise
    recovered = engine.core.stats()["recovered_records"]
    logs.log(
        logging.INFO,
        "open",
        f"{'created' if new else 'opened'} the cluster at {directory}"
        + (f", after recovering {recovered} commits from the log" if recovered else ""),
        path=str(directory),
        created=new,
        recovered=recovered,
    )
    if key is not None and key.key_provider == "keyring":
        try:
            if not cluster.encryption.status()["recovery_key"]:
                warnings.warn(
                    f"the cluster at {directory} opens only for this Windows account on this "
                    "machine. Without either, its data is lost. Call "
                    "cluster.encryption.create_recovery_key() once, and keep the key it returns "
                    "somewhere else",
                    NoRecoveryKeyWarning,
                    skip_file_prefixes=PACKAGE,
                )
        except BaseException:  # the program turns warnings into errors
            cluster.close()
            raise
    return cluster


class Cluster:
    """An open cluster: ``cluster["shop"]`` is its database ``shop``.

    Use it in a ``with`` block, or call ``close()`` at the end. All threads can
    share one. A read works on a snapshot, so it never waits for a transaction.
    Every write is a transaction: a single operation commits on its own, and
    ``transaction()`` makes several of them one.
    """

    def __init__(
        self, engine: StorageEngine, config: Config, encryption: Encryption | None = None
    ) -> None:
        self._engine = engine
        #: The Rust engine, for what only clusters on disk have; ``None`` in memory.
        self._core: Core | None = getattr(engine, "core", None)
        self._config = config
        self._encryption = ClusterEncryption(self, encryption)
        self._gate = _Gate()
        self._auto = AutoCommit(self)
        self._at_once = AtOnce(self)
        self._metrics = Metrics(config.slow_query_threshold, config.redact_literals)
        #: Compiled filters and their plans (M6 design, step 4).
        self._plans = Plans(config)
        #: The indexed fields for which it is noted that they held a text.
        self._texts: Known = {}
        #: What the setup file says, if the cluster was opened with one.
        self._setup: Setup | None = None
        #: What ``@db.<collection>.rule`` checks, by database and collection.
        self._rules: dict[str, dict[str, Rules]] = {}
        self._health = Health(
            self._core,
            getattr(engine, "path", None),
            config.min_free_space,
            config.wal_segment_size,
        )
        # Every snapshot handed out, with its lease: the maintenance thread
        # expires those open too long. Weak, so tracking keeps none alive.
        self._snapshots: weakref.WeakKeyDictionary[Snapshot, Lease] = weakref.WeakKeyDictionary()
        self._snapshots_lock = threading.Lock()
        self._commits = 0  # commits since the cluster opened (approximate)
        self._backing_up = threading.Lock()
        #: Held while migrations are applied to a database, by its name.
        self._migrating: dict[str, threading.Lock] = {}
        #: Makes backups by itself, if the settings say so.
        self._schedule: Schedule | None = None
        try:
            self._check_layout()  # before anything writes
            self._drop_unfinished_indexes()
            self._health.look()
            self._maintenance = Maintenance(self)
            self._maintenance.start()
            backups = config.backup_folder
            if self._core is not None and backups and not math.isinf(config.backup_every):
                schedule = Schedule(self, backups)
                schedule.start()
                self._schedule = schedule
        except BaseException:
            with contextlib.suppress(SenoritaError):
                engine.close()
            raise

    # --- public API -------------------------------------------------------------

    @property
    def config(self) -> Config:
        """The settings that the cluster was opened with."""
        return self._config

    @property
    def closed(self) -> bool:
        """Whether the cluster is closed."""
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
        """The names of the databases, in order."""
        with self._snapshot() as snapshot:
            return _catalog.list_dbs(snapshot)

    def create_database(self, name: str, *, exist_ok: bool = False) -> Database:
        """Create an empty database. Writing does not need this: the first write
        creates the database and the collection that it goes to.

        Raises ``AlreadyExistsError`` if the database exists, unless ``exist_ok``.
        """
        db = self.database(name)

        def op(view: Snapshot, batch: WriteBatch) -> None:
            if _catalog.get_db(view, name) is not None:
                if exist_ok:
                    return
                raise AlreadyExistsError(f"database {shown(name)} already exists")
            _catalog.put_db(batch, name)

        self._auto._write(op)
        return db

    def drop_database(self, name: str) -> bool:
        """Drop a database and all its collections. Returns False if it did not exist."""
        validate_database_name(name)
        return self._auto._write(lambda view, batch: _catalog.drop_db(view, batch, name))

    def transaction(self) -> Transaction:
        """Begin a transaction, with snapshot isolation.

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
        backoff); then the conflict is raised. While its last attempts run, no
        other write is committed (for 5 seconds at most), so that they succeed.
        Any other exception rolls back and propagates at once.
        """
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValidationError("max_retries must be a non-negative int")
        return self._transact(lambda txn: done(fn(txn, *args, **kwargs), fn), max_retries + 1)

    def _transact(self, work: Callable[[Transaction], T], attempts: int) -> T:
        """``work(txn)`` in a transaction, and its commit. After a conflict, both
        are done again, ``attempts`` times in all. The last ones run alone (see
        ``_Gate``): of many at the same records, all get their turn."""
        attempt = 1
        while True:
            alone = None
            if attempt > 1 and (attempt > OPTIMISTIC_ATTEMPTS or attempt == attempts):
                alone = self._gate.enter_exclusive(FUNCTION_ALONE)
            try:
                with self.transaction() as txn:
                    return work(txn)
            except WriteConflict:
                if attempt == attempts:
                    raise
            finally:
                if alone is not None:
                    self._gate.exit_exclusive(alone)
            _backoff(attempt)
            attempt += 1

    def stats(self) -> dict[str, Any]:
        """How much there is: ``databases``, ``collections`` and ``records``. Also
        the ``engine``, how many snapshots are open (``open_snapshots``: those of
        transactions and cursors), the age of the oldest in seconds
        (``oldest_snapshot_age``), and the last error of the background work
        (``maintenance_error``).

        This counts every record, so it takes a while on a big cluster;
        :meth:`metrics` does not.
        """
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
            "maintenance_error": self._maintenance.error,
        }

    def close(self) -> None:
        """Close the cluster. From then on its operations raise
        ``InvalidOperation``, and closing it again does nothing. If a backup is
        being made that the settings ask for, this waits until it is complete."""
        if self._schedule is not None:
            self._schedule.stop()
        self._maintenance.stop()
        if self._engine.closed:
            return
        try:
            archive(self)  # what is new since the last round
        except SenoritaError as exc:
            logs.log(
                logging.WARNING,
                "archive",
                f"the end of the log is not in the archive yet, but will be after the next "
                f"start: {exc}",
            )
        try:
            self._engine.close()
        finally:
            for _, lease in self._open_snapshots():  # who reads from them stops at once
                lease.expired = lease.expired or "cluster is closed"

    # --- backups ----------------------------------------------------------------------

    def backup(
        self,
        target: str | os.PathLike[str],
        *,
        incremental: bool = False,
        full_every: float | str | None = _backup.FULL_EVERY,
        encryption: Encryption | None = None,
    ) -> BackupInfo:
        """Copy the cluster into ``target``, a missing or empty folder, while
        it is in use. The copy is the state at the end of the call;
        :func:`senorita.restore` makes a cluster of it.

        ``incremental=True`` copies only what changed since the newest backup
        in the same parent folder, which it needs from then on. It makes a full
        backup if there is none, if one that it needs lost a file, or if the last
        full one is older than ``full_every`` (``None``: any age will do).

        A backup of an encrypted cluster is encrypted with the same keys, and
        opens with what opens the cluster now, or with ``encryption``.
        """
        self._check_open()
        while not self._backing_up.acquire(blocking=False):
            # One that the cluster makes by itself is no mistake of the caller.
            if self._schedule is None or not self._schedule.busy:
                raise InvalidOperation("another backup of this cluster is running")
            time.sleep(0.05)
        try:
            return _backup.back_up(
                self,
                target,
                incremental=incremental,
                full_every=full_every,
                encryption=encryption,
            )
        finally:
            self._backing_up.release()

    # --- integrity --------------------------------------------------------------------

    def check(self, deep: bool = False, *, strict: bool = True) -> dict[str, Any]:
        """Look for damage. Returns a summary, or raises ``CorruptionError`` if
        there is any.

        This checks the structure of every tree (key order, page links, overflow
        chains) and that the catalog fits the trees. ``deep=True`` also reads
        every page from the disk, accounts for every page, and compares every
        index with the records. Reads and writes go on meanwhile.

        ``strict=False`` never raises for damage: the summary has ``ok`` and the
        list of ``problems``.
        """
        self._check_open()
        problems, trees = integrity.check(self, deep)
        if problems and strict:
            some = "; ".join(str(problem) for problem in problems[:5])
            more = f"; and {len(problems) - 5} more" if len(problems) > 5 else ""
            raise CorruptionError(f"the cluster has {len(problems)} problems: {some}{more}")
        return {
            "engine": self._engine.name,
            "ok": not problems,
            "trees": trees,
            "problems": problems,
        }

    def repair(self) -> RepairReport:
        """Fix what can be fixed without losing a record: build damaged or wrong
        indexes again, and find lost space. Works while the cluster is
        read-only because of the damage, and ends that if nothing is left.

        Damage to the records themselves stays, and the report says so. Then
        :func:`senorita.restore` a backup, or :func:`senorita.salvage` what is
        left.
        """
        self._check_open()
        return integrity.repair(self)

    def compact(self) -> CompactReport:
        """Make the data file smaller: free what old versions and deleted
        records take, and move pages from the end of the file into the gaps.

        Worth it after deleting a lot, because new records reuse free space
        anyway. Reads and writes go on meanwhile. It needs some room on the disk
        for the log.
        """
        run = Compacting(self)
        while not run.step():
            time.sleep(PAUSE)
        return run.report()

    # --- observability ----------------------------------------------------------------

    def health(self) -> dict[str, Any]:
        """Whether the cluster works. ``status`` is:

        * ``"ok"``.
        * ``"degraded"``: it can be used, but something needs attention:
          ``maintenance_error``, ``checkpoint_failure``, ``archive_error`` or
          ``backup_error`` says what.
        * ``"read-only"``: nothing can be written, because of ``cause`` (the disk
          is full, something is damaged, or a sync failed), with ``reason``,
          ``since`` and ``advice``.
        """
        self._check_open()
        self._health.look()
        core = self._core
        errors = {
            "maintenance_error": self._maintenance.error,
            "checkpoint_failure": None if core is None else core.checkpoints()["failure"],
            "archive_error": self._maintenance.archive_error,
            "backup_error": None if self._schedule is None else self._schedule.error,
        }
        out = self._health.status()
        if out["status"] == "ok" and any(errors.values()):
            out["status"] = "degraded"
        return out | errors

    def resume_writes(self) -> None:
        """Allow writing again after damage was found, without repairing it. For
        somebody who knows that the damage does not matter, or who wants to
        delete what is damaged."""
        self._check_open()
        self._health.resume("resume_writes() was called")

    def metrics(self) -> dict[str, Any]:
        """Numbers since the cluster was opened: how many operations of each
        kind, how long they took (in seconds), commits, the cache, the log, the
        disk and more. ``latch`` says how long the storage engine's latch was
        held and waited for, by who held it: reads and commits pause while
        anyone holds it. :meth:`metrics_text` has the same for Prometheus."""
        self._check_open()
        counts = self._metrics.counts()
        now = time.monotonic()
        ages = [now - lease.taken for _, lease in self._open_snapshots()]
        out: dict[str, Any] = {
            "operations": {
                name: {**times.summary(), "errors": counts[f"errors.{name}"]}
                for name, times in self._metrics.latency.items()
            },
            "slow": counts["slow"],
            "commits": {"done": self._commits, "conflicts": counts["conflicts"]},
            "snapshots": {"open": len(ages), "oldest_age": max(ages, default=0.0)},
            "expired_deleted": counts["expired"],
            "health": {
                "read_only": self._health.read_only,
                "maintenance_failures": self._maintenance.failures,
            },
        }
        core = self._core
        if core is not None:
            stats = core.stats()
            checkpoints = core.checkpoints()
            page_size = stats["page_size"]
            out["commits"]["done"] = stats["commits"]
            out |= {
                "cache": {
                    "hits": stats["cache_hits"],
                    "misses": stats["cache_misses"],
                    "evictions": stats["cache_evictions"],
                    "dirty_pages": stats["dirty_pages"],
                },
                "log": {
                    "written_bytes": stats["wal_written"],
                    "since_checkpoint_bytes": stats["wal_lsn"] - stats["checkpoint_lsn"],
                    "segments": stats["wal_segments"],
                    "sync": stats["sync_times"],
                },
                "latch": {"held": stats["latch_held"], "waited": stats["latch_waited"]},
                "checkpoints": {key: checkpoints[key] for key in ("done", "failed", "age", "took")},
                "storage": {
                    "file_bytes": stats["page_count"] * page_size,
                    "free_bytes": stats["free_pages"] * page_size,
                    "disk_free_bytes": self._health.disk_free(),
                },
                "scrub": {key: counts[f"scrub.{key}"] for key in ("checked", "healed", "damaged")},
            }
            behind = core.archive_behind()
            if behind is not None:
                out["archive"] = {"behind_bytes": behind}
            with self._snapshot() as view:
                last = _catalog.last_backup(view)
            age = None if last is None else time.time() - last["time"].timestamp()
            out["backups"] = {"age": age, "failed": counts["backups.failed"]}
        return out

    def metrics_text(self) -> str:
        """:meth:`metrics` in the text format of Prometheus, for an endpoint such
        as ``/metrics``."""
        return prometheus(self.metrics())

    def doctor(self) -> list[Finding]:
        """Look at how the cluster is deployed: the disk, the folder and who may
        read it, the clock, encryption, backups and more. Changes nothing.
        Returns the findings, the worst first; ``str()`` of one reads well."""
        self._check_open()
        return examine(self)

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

    def _check_layout(self) -> None:
        """Refuse a cluster that a newer Senorita laid out (M7 design, step 3)."""
        with self._snapshot() as view:
            _catalog.check_layout(view)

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

        self._auto._write(op)

    def _check_open(self) -> None:
        if self._engine.closed:
            raise InvalidOperation("cluster is closed")

    def _commit(self, batch: WriteBatch, read_ts: int | None, sync: bool | None = None) -> int:
        """Every commit goes through here. Returns its timestamp. ``sync``: whether to
        wait until it is on the disk (``None``: as ``durability`` says)."""
        self._health.check()
        start = perf_counter_ns()
        error: BaseException | None = None
        try:
            ts = self._engine.commit(batch, read_ts, sync=sync)
        except WriteConflict:
            self._metrics.count("conflicts")  # routine, not an error
            raise
        except BaseException as exc:
            error = exc
            if isinstance(exc, StorageError):
                self._health.failed(exc)
            raise
        finally:
            self._metrics.finish("commit", perf_counter_ns() - start, error)
        self._commits += 1
        return ts

    def _snapshot(self, kind: LeaseKind = "operation", at_once: bool = False) -> Snapshot:
        """A snapshot of the newest state, for one ``kind`` of use (see
        ``Lease``). Release it when done (``with``). ``at_once``: see ``AtOnce``."""
        self._check_open()
        snapshot = self._engine.snapshot(at_once)
        with self._snapshots_lock:
            self._snapshots[snapshot] = Lease(kind)
        return snapshot

    def _cursor_lease(self, snapshot: Snapshot) -> Lease:
        """Hand ``snapshot`` (from ``_snapshot()``) to a cursor: from now on it
        expires once the cursor goes unread for ``cursor_idle_timeout``."""
        with self._snapshots_lock:
            lease = self._snapshots[snapshot]
        lease.kind = "cursor"
        return lease

    def _open_snapshots(self) -> list[tuple[Snapshot, Lease]]:
        with self._snapshots_lock:
            items = list(self._snapshots.items())
        return [(s, lease) for s, lease in items if not s.released]

    def _ensure_collection(
        self,
        view: Snapshot,
        batch: WriteBatch,
        db: str,
        coll: str,
        key: str = _catalog.DEFAULT_KEY,
    ) -> TreeId:
        """Tree of ``db.coll``; adds catalog entries to ``batch`` when it does not
        exist yet, with ``key`` as the field that identifies a record."""
        meta = _catalog.get_coll(view, db, coll)
        if meta is not None:
            return int(meta["tree"])
        if _catalog.get_db(view, db) is None:
            _catalog.put_db(batch, db)
        tree = _catalog.allocate_tree(view, batch)
        _catalog.put_coll(batch, db, coll, _catalog.new_collection_meta(tree, key))
        return tree
