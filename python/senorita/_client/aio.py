"""The asyncio API (plan 8.8; M3 design 7.5).

``senorita.open_async()`` opens a cluster for use from ``asyncio``. The async
classes mirror the sync ones method for method. Every method that may touch
the storage engine or a file is a coroutine that runs the sync implementation
in the cluster's own thread pool, so the event loop is never blocked; the
engine releases the GIL for real work, so those threads run in parallel.

Most reads find what they need in the cache, and take less time than it takes to
wake a thread. So a read is first tried on the event loop's own thread, on a
snapshot that never waits (``transaction.AtOnce``). Where it would have to, for the
disk or for a commit, or if it is more than a moment's work, it stops, and
the thread pool does it from the beginning (``AsyncDatabase._read``).

* **Handles stay synchronous:** ``cluster["shop"]["orders"]`` needs no
  ``await``, and neither do cursor modifiers such as ``sort`` or ``limit``.
  ``find()`` and ``aggregate()`` validate their arguments at once, as in the
  sync API.
* **Cancellation:** work already running in a thread cannot be stopped
  midway, so a cancelled caller gets ``CancelledError`` once that work has
  finished. A commit that has started therefore completes, and nothing keeps
  running on the caller's behalf afterwards. A transaction whose
  ``async with`` block ends with an exception, cancellation included, rolls
  back.
* **Backpressure:** at most ``max_concurrent_ops`` operations of each event loop
  run or wait for a thread at once; more callers wait their turn.
* Several event loops can share a cluster, in threads of their own or one after
  another: a call answers the loop that it came from.
* Functions below ``@db.transaction`` and its relatives are in
  ``_async_functions.py``, the threads in ``_runner.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import itertools
import os
from collections import deque
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from time import monotonic
from types import TracebackType
from typing import (
    Any,
    Concatenate,
    NoReturn,
    ParamSpec,
    Protocol,
    Self,
    TypeVar,
    cast,
    overload,
)

from .._config import Config
from .._core import NotAtOnce
from .._query import Condition
from .._query.builder import Descending, Field
from .._query.limits import size_of
from .._query.text import Template
from ..errors import InvalidOperation, SenoritaError, ValidationError
from ..storage import CHUNK_BYTES
from . import migrations as _migrations
from ._async_functions import again, changing, in_transaction, with_rule
from ._functions import identity, on_behalf, running
from ._ndjson import ImportResult
from ._planner import Explain, Match
from ._runner import Runner, settle
from .aggregation import AggregationCursor
from .backup import BackupInfo
from .cluster import Cluster, open_cluster
from .collection import Collection, Filter, Projection, Timeout, Update
from .compaction import Compacting, CompactReport
from .cursor import Cursor, _positive_arg
from .database import Database
from .doctor import Finding
from .encryption import PAUSE, Encryption
from .integrity import RepairReport
from .migrations import AppliedMigration, Migration
from .records import Record
from .results import DeleteResult, InsertManyResult, InsertOneResult, ReturnDocument, UpdateResult
from .selection import Groups, Selection, every_record
from .transaction import AutoCommit, Transaction

__all__ = [
    "AsyncAggregationCursor",
    "AsyncCluster",
    "AsyncClusterEncryption",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncGroups",
    "AsyncSelection",
    "AsyncTransaction",
    "open_async",
]

T = TypeVar("T")
P = ParamSpec("P")
R = TypeVar("R")
Rule = TypeVar("Rule", bound=Callable[..., Any])
Doc = dict[str, Any]
Row = tuple[Doc, Match | None]

#: Records an async cursor fetches per trip to the thread pool: few at first,
#: so a query that stops early reads little, then more.
_FIRST_BATCH = 64
_MAX_BATCH = 1024
#: Handles that a cluster keeps for ``AsyncDatabase._quick()``.
_QUICKS = 1000
#: A thread collects the records of a list for so many seconds at a time, and looks at
#: the clock after so many records.
_TRIP = 0.05
_LOOK = 128


def _async_repr(sync: object) -> str:
    """The sync object's repr, marked async: ``<Database 'shop'>`` becomes
    ``<AsyncDatabase 'shop'>``."""
    return f"<Async{repr(sync).removeprefix('<')}"


def open_async(
    path: str | os.PathLike[str] | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **overrides: Any,
) -> _Opening[AsyncCluster]:
    """Open a cluster for ``asyncio``; the arguments are those of :func:`senorita.open_cluster`.

    Await it, or use it as an async context manager, which closes the cluster
    when the block ends::

        async with senorita.open_async("./data", create=True) as cluster:
            orders = cluster["shop"]["orders"]
            await orders.insert_one({"total": 42})

    Opening, which may replay the write-ahead log, runs off the event loop.
    """
    opener = functools.partial(
        open_cluster, path, create=create, config=config, encryption=encryption, **overrides
    )
    return _Opening(opener, AsyncCluster)


class _Opening[Opened: AsyncCluster | AsyncDatabase]:
    """What :func:`open_async` returns: awaitable, and an async context manager."""

    def __init__(self, opener: Callable[[], Any], made: Callable[[Any, Runner], Opened]) -> None:
        self._opener = opener  # gives a cluster or a database, in a thread
        self._made = made
        self._opened: Opened | None = None

    async def _open(self) -> Opened:
        runner = Runner()
        opened: list[Any] = []
        try:
            await runner.run(self._open_in_pool, runner, opened)
            return self._made(opened[0], runner)
        except BaseException:
            try:
                # Whoever was cancelled meanwhile does not get it, and nobody else could
                # close it.
                for cluster in opened:
                    with contextlib.suppress(SenoritaError):
                        await runner.run(cluster.close)
            finally:
                runner.shutdown()
            raise

    def _open_in_pool(self, runner: Runner, opened: list[Any]) -> None:
        opened.append(self._opener())
        runner.start_threads()

    def __await__(self) -> Generator[Any, None, Opened]:
        return self._open().__await__()

    async def __aenter__(self) -> Opened:
        self._opened = await self._open()
        return self._opened

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._opened is not None:
            await self._opened.close()


class AsyncCluster:
    """A cluster for ``asyncio``: the async counterpart of :class:`Cluster`.

    Open one with :func:`open_async`. Share it between tasks, also of several
    event loops. ``sync`` is the underlying :class:`Cluster`, for code that runs
    in threads.
    """

    def __init__(self, cluster: Cluster, runner: Runner) -> None:
        self._sync = cluster
        self._runner = runner
        runner.limit(cluster.config.max_concurrent_ops)

    @property
    def sync(self) -> Cluster:
        """The :class:`Cluster` underneath, for code that runs in threads, such as
        a web framework's plain functions."""
        return self._sync

    @property
    def config(self) -> Config:
        """The settings that the cluster was opened with."""
        return self._sync.config

    @property
    def closed(self) -> bool:
        """Whether the cluster is closed."""
        return self._sync.closed

    @property
    def encryption(self) -> AsyncClusterEncryption:
        """Encryption at rest: its state, the recovery key and changing keys."""
        return AsyncClusterEncryption(self)

    def database(self, name: str) -> AsyncDatabase:
        """A handle to a database. It is created on first write if it does not exist."""
        return AsyncDatabase(self, self._sync.database(name))

    def __getitem__(self, name: str) -> AsyncDatabase:
        return self.database(name)

    async def list_databases(self) -> list[str]:
        """The names of the databases, in order."""
        return await self._run(self._sync.list_databases)

    async def create_database(self, name: str, *, exist_ok: bool = False) -> AsyncDatabase:
        """Create an empty database (see :meth:`Cluster.create_database`)."""
        database = await self._run(self._sync.create_database, name, exist_ok=exist_ok)
        return AsyncDatabase(self, database)

    async def drop_database(self, name: str) -> bool:
        """Drop a database and all its collections. Returns False if it did not exist."""
        return await self._run(self._sync.drop_database, name)

    def transaction(self) -> AsyncTransaction:
        """A transaction, with snapshot isolation (see :meth:`Cluster.transaction`).

        ``async with cluster.transaction() as txn:`` commits when the block
        ends and rolls back if it raises. ``txn = await cluster.transaction()``
        starts one without a block.
        """
        return AsyncTransaction(self)

    async def run_transaction(
        self, fn: Callable[..., Awaitable[T]], /, *args: Any, max_retries: int = 5, **kwargs: Any
    ) -> T:
        """Run ``await fn(txn, *args, **kwargs)`` in a transaction and commit it.

        On ``WriteConflict`` the whole function runs again, in a new
        transaction, at most ``max_retries`` more times (with a jittered
        backoff); then the conflict is raised. While its last attempts run, no
        other write is committed (for 5 seconds at most), so that they succeed.
        Any other exception rolls back and propagates at once.
        """
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValidationError("max_retries must be a non-negative int")

        async def once() -> T:
            async with self.transaction() as txn:
                return await fn(txn, *args, **kwargs)

        return await again(self._runner, self._sync, once, max_retries + 1)

    async def stats(self) -> dict[str, Any]:
        """The numbers of databases, collections and records (see
        :meth:`Cluster.stats`)."""
        return await self._run(self._sync.stats)

    async def backup(
        self,
        target: str | os.PathLike[str],
        *,
        incremental: bool = False,
        full_every: float | str | None = "7d",
        encryption: Encryption | None = None,
    ) -> BackupInfo:
        """Copy the cluster while it is in use (see :meth:`Cluster.backup`)."""
        return await self._run(
            self._sync.backup,
            target,
            incremental=incremental,
            full_every=full_every,
            encryption=encryption,
        )

    async def check(self, deep: bool = False, *, strict: bool = True) -> dict[str, Any]:
        """Look for damage (see :meth:`Cluster.check`)."""
        return await self._run(self._sync.check, deep, strict=strict)

    async def repair(self) -> RepairReport:
        """Fix what can be fixed without losing a record (see :meth:`Cluster.repair`)."""
        return await self._run(self._sync.repair)

    async def compact(self) -> CompactReport:
        """Make the data file smaller (see :meth:`Cluster.compact`).

        This goes step by step, so it neither keeps a thread nor delays a
        cancelled caller. After a cancellation, the cluster goes on in the
        background."""
        run = await self._run(Compacting, self._sync)
        while not await self._run(run.step):
            await asyncio.sleep(PAUSE)
        return await self._run(run.report)

    async def health(self) -> dict[str, Any]:
        """Whether the cluster works (see :meth:`Cluster.health`)."""
        return await self._run(self._sync.health)

    async def resume_writes(self) -> None:
        """Allow writing again after damage was found (see :meth:`Cluster.resume_writes`)."""
        await self._run(self._sync.resume_writes)

    async def metrics(self) -> dict[str, Any]:
        """Numbers since the cluster was opened (see :meth:`Cluster.metrics`)."""
        return await self._run(self._sync.metrics)

    async def metrics_text(self) -> str:
        """:meth:`metrics` in the text format of Prometheus."""
        return await self._run(self._sync.metrics_text)

    async def doctor(self) -> list[Finding]:
        """Look at how the cluster is deployed (see :meth:`Cluster.doctor`)."""
        return await self._run(self._sync.doctor)

    async def close(self) -> None:
        """Close the cluster, off the event loop, then its threads. Idempotent."""
        try:
            if not self._sync.closed:
                await self._run(self._sync.close)
        finally:
            self._runner.shutdown()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    def __repr__(self) -> str:
        return _async_repr(self._sync)

    async def _run(self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        return await self._runner.run(fn, *args, **kwargs)


class AsyncClusterEncryption:
    """The async counterpart of :class:`ClusterEncryption`."""

    def __init__(self, cluster: AsyncCluster) -> None:
        self._cluster = cluster
        self._sync = cluster.sync.encryption

    @property
    def enabled(self) -> bool:
        """Whether the cluster is encrypted."""
        return self._sync.enabled

    async def status(self) -> dict[str, Any]:
        """Whether it is encrypted, and how (see :meth:`ClusterEncryption.status`)."""
        return await self._cluster._run(self._sync.status)

    async def create_recovery_key(self) -> str:
        """Make a recovery key and return it, this once (see
        :meth:`ClusterEncryption.create_recovery_key`)."""
        return await self._cluster._run(self._sync.create_recovery_key)

    async def change_provider(self, encryption: Encryption) -> None:
        """Open the cluster with another provider, passphrase or key from now on
        (see :meth:`ClusterEncryption.change_provider`)."""
        await self._cluster._run(self._sync.change_provider, encryption)

    async def rotate_master_key(self, encryption: Encryption | None = None) -> str | None:
        """Replace the key that protects the data keys (see
        :meth:`ClusterEncryption.rotate_master_key`)."""
        return await self._cluster._run(self._sync.rotate_master_key, encryption)

    async def rotate_data_key(self) -> None:
        """Encrypt everything again with a new key (see
        :meth:`ClusterEncryption.rotate_data_key`). If the caller is cancelled,
        the cluster goes on with it in the background."""
        await self._cluster._run(self._sync._start_rotation)
        await self._finish()

    async def enable(self, encryption: Encryption) -> None:
        """Encrypt a cluster that is not encrypted yet (see
        :meth:`ClusterEncryption.enable`). If the caller is cancelled, the cluster
        goes on with it in the background."""
        await self._cluster._run(self._sync._start_enabling, encryption)
        await self._finish()

    async def _finish(self) -> None:
        """Step by step, so it neither keeps a thread nor delays a cancelled
        caller. After a cancellation, the cluster goes on in the background."""
        while (pause := await self._cluster._run(self._sync._step)) is not None:
            await asyncio.sleep(pause)

    def __repr__(self) -> str:
        return _async_repr(self._sync)


class AsyncDatabase:
    """The async counterpart of :class:`Database`."""

    def __init__(self, cluster: AsyncCluster, database: Database) -> None:
        self._cluster = cluster
        self._sync = database

    @property
    def _runner(self) -> Runner:
        return self._cluster._runner

    def _quick(self, collection: Collection) -> Collection | None:
        """A handle of ``collection``, one of its own, for reads on the thread of the
        event loop: they raise ``NotAtOnce`` where they would hold it up. ``None``: it
        has to be a thread, because the database is not open yet, or is one of a
        transaction."""
        has = self._sync.__dict__  # it opens itself if it is asked for more
        context, database, name = has.get("_own"), has.get("_name"), collection._name
        if type(context) is not AutoCommit or database is None:
            return None
        cluster = context._cluster
        kept = cluster._at_once.kept
        quick = kept.get((database, name))
        if quick is None:
            if len(kept) >= _QUICKS:
                kept.clear()
            quick = Collection(Database(cluster, database, cluster._at_once), name)
            kept[database, name] = quick
        return quick

    async def _read(self, collection: Collection, read: Callable[[Collection], T]) -> T:
        """``read(collection)``: here and now if that takes no time, else in a
        thread."""
        runner, quick = self._runner, self._quick(collection)
        if quick is not None:
            try:
                found = await runner.at_once(read, quick)
                collection._key = quick._key  # it may have learnt that
                return found
            except NotAtOnce:
                pass
        return await runner.run(read, collection)

    async def _ready(self) -> None:
        """Open it, if it is one that opens itself."""

    def _cursor[C](self, make: Callable[[], C]) -> C:
        """``make()``: the cursor behind an async one."""
        return make()

    @property
    def name(self) -> str:
        """The database's name."""
        return self._sync.name

    @property
    def cluster(self) -> AsyncCluster:
        """The cluster that it belongs to."""
        return self._cluster

    def collection(self, name: str) -> AsyncCollection:
        """A handle to a collection. It is created on first write if it does not exist."""
        return AsyncCollection(self, self._sync.collection(name))

    def __getitem__(self, name: str) -> AsyncCollection:
        return self.collection(name)

    def __getattr__(self, name: str) -> AsyncCollection:
        if name.startswith("_"):  # also what is not there yet while this is made
            raise AttributeError(name)
        collection = AsyncCollection(self, getattr(self._sync, name))
        self.__dict__[name] = collection  # from now on, Python finds it by itself
        return collection

    async def close(self) -> None:
        """Close the database, and with it the cluster (see
        :meth:`Database.close`)."""
        await self._cluster.close()

    async def __aenter__(self) -> Self:
        await self._ready()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def list_collections(self) -> list[str]:
        """The names of its collections, in order."""
        return await self._run(self._sync.list_collections)

    async def create_collection(
        self, name: str, *, key: str | None = None, exist_ok: bool = False
    ) -> AsyncCollection:
        """Create an empty collection (see :meth:`Database.create_collection`)."""
        collection = await self._run(self._sync.create_collection, name, key=key, exist_ok=exist_ok)
        return AsyncCollection(self, collection)

    async def drop_collection(self, name: str) -> bool:
        """Drop a collection and its records. Returns False if it did not exist."""
        return await self._run(self._sync.drop_collection, name)

    async def drop(self) -> bool:
        """Drop this database and all its collections. False if it did not exist."""
        return await self._run(self._sync.drop)

    async def exists(self) -> bool:
        """Whether the database exists."""
        return await self._run(self._sync.exists)

    async def rename(self, new_name: str) -> AsyncDatabase:
        """Rename this database. Returns a handle with the new name."""
        renamed = await self._run(self._sync.rename, new_name)
        return AsyncDatabase(self.cluster, renamed)

    def transaction(
        self,
        function: Callable[P, Coroutine[Any, Any, R]] = ...,  # type: ignore[assignment]
        /,
    ) -> Callable[P, Coroutine[Any, Any, R]]:
        """For the line above an ``async def`` whose changes belong together (see
        :meth:`Database.transaction`)::

            @db.transaction
            async def transfer(sender, receiver, amount):
                await db.accounts.where(name=sender).update(t"balance -= {amount}")
                await db.accounts.where(name=receiver).update(t"balance += {amount}")


            await transfer("Asha", "Ravi", 200)

        A transaction does one thing at a time. A task that is started in the
        function, as ``asyncio.gather()`` does, cannot use the database until the
        function has returned.
        """
        return in_transaction(self, function)

    async def migrate(self, migrations: Sequence[Migration]) -> list[AppliedMigration]:
        """Apply the ``migrations`` that this database has not had yet (see
        :meth:`Database.migrate`).

        An ``up`` that is an ``async def`` gets an :class:`AsyncDatabase`. Any
        other gets a :class:`Database` and runs in a thread, so both APIs can
        share a list.
        """
        loop = asyncio.get_running_loop()
        owner = identity()

        def call(up: Callable[[Any], Any], database: Database) -> Any:
            if not inspect.iscoroutinefunction(up):
                return up(database)
            work = up(AsyncDatabase(self.cluster, database))
            return asyncio.run_coroutine_threadsafe(work, loop).result()

        # Not in the cluster's threads: the operations of an async ``up`` need
        # those, while this one only waits.
        run = asyncio.to_thread(on_behalf, owner, _migrations.migrate, self._sync, migrations, call)
        return await settle(asyncio.ensure_future(run))

    async def migrations(self) -> list[AppliedMigration]:
        """The migrations that were applied, by version."""
        return await self._run(self._sync.migrations)

    async def stats(self) -> dict[str, Any]:
        """The numbers of its collections and records (see :meth:`Database.stats`)."""
        return await self._run(self._sync.stats)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, AsyncDatabase) and other._sync == self._sync

    def __hash__(self) -> int:
        return hash(self._sync)

    def __repr__(self) -> str:
        return _async_repr(self._sync)

    async def _run(self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        return await self._runner.run(fn, *args, **kwargs)


class AsyncRecords:
    """What an async collection and an :class:`AsyncSelection` have in common.
    The words that only say which records are meant need no ``await``."""

    __slots__ = ()

    def _selected(self) -> Selection:
        raise NotImplementedError

    @property
    def _home(self) -> AsyncDatabase:
        """Their database, which has the threads. (Not the threads themselves: a
        program can keep a selection longer than ``db`` is open.)"""
        raise NotImplementedError

    async def _run(self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        return await self._home._runner.run(fn, *args, **kwargs)

    async def _ask(self, ask: Callable[[Selection], T]) -> T:
        """``ask(selection)``, which only reads (see ``AsyncDatabase._read``)."""
        records = self._selected()
        return await self._home._read(records._collection, lambda coll: ask(records._on(coll)))

    # --- which records ----------------------------------------------------------------

    def where(self, /, *conditions: Template | Condition, **values: Any) -> AsyncSelection:
        """The records that match (see :meth:`Collection.where`)."""
        return AsyncSelection(self._home, self._selected().where(*conditions, **values))

    def all(self) -> AsyncSelection:
        """Every record. Only ``update()`` and ``delete()`` need it (see
        :meth:`Collection.all`)."""
        return AsyncSelection(self._home, self._selected().all())

    def sort(self, /, *fields: str | Field | Descending) -> AsyncSelection:
        """In the order of a field: ``sort("price")``, or ``sort("-price")`` for the
        highest first."""
        return AsyncSelection(self._home, self._selected().sort(*fields))

    def limit(self, count: int) -> AsyncSelection:
        """At most ``count`` records."""
        return AsyncSelection(self._home, self._selected().limit(count))

    def skip(self, count: int) -> AsyncSelection:
        """Without the first ``count`` records."""
        return AsyncSelection(self._home, self._selected().skip(count))

    def only(self, /, *fields: str) -> AsyncSelection:
        """Records with nothing but these fields: ``only("name", "price")``."""
        return AsyncSelection(self._home, self._selected().only(*fields))

    # --- the records ------------------------------------------------------------------

    def __aiter__(self) -> AsyncIterator[Record]:
        cursor = self._home._cursor(self._selected()._cursor)
        return cast("AsyncIterator[Record]", AsyncCursor(self._home, cursor))

    def __bool__(self) -> NoReturn:
        # It would always be true, because the answer has to be awaited.
        raise TypeError("to ask whether there is a record, write: if await ....first()")

    async def first(self) -> Record | None:
        """The first record, or ``None`` if there is none."""
        return await self._ask(Selection.first)

    async def show(self, count: int = 20) -> None:
        """Print the first ``count`` records as a table, and how many more there
        are."""
        return await self._run(self._selected().show, count)

    # --- numbers ----------------------------------------------------------------------

    async def count(self) -> int:
        """How many records there are."""
        return await self._ask(Selection.count)

    async def sum(self, field: str) -> Any:
        """The sum of the numbers in ``field`` (see :meth:`Selection.sum`)."""
        return await self._ask(lambda records: records.sum(field))

    async def average(self, field: str) -> Any:
        """The average of the numbers in ``field`` (see
        :meth:`Selection.average`)."""
        return await self._ask(lambda records: records.average(field))

    async def min(self, field: str) -> Any:
        """The least value of ``field`` (see :meth:`Selection.min`)."""
        return await self._ask(lambda records: records.min(field))

    async def max(self, field: str) -> Any:
        """The greatest value of ``field`` (see :meth:`Selection.max`)."""
        return await self._ask(lambda records: records.max(field))

    async def distinct(self, field: str) -> list[Any]:
        """The different values of ``field`` (see :meth:`Selection.distinct`)."""
        return await self._ask(lambda records: records.distinct(field))

    def group(self, /, *fields: str) -> AsyncGroups:
        """The records by the value of a field:
        ``await db.orders.group("product").sum("pieces")`` (see
        :meth:`Selection.group`)."""
        return AsyncGroups(self._home, self._selected().group(*fields))


class AsyncSelection(AsyncRecords):
    """The async counterpart of :class:`Selection`::

    async for product in db.products.where(t"price < 100").sort("price"):
        print(product.name, product.price)
    await db.products.where(name="Mug").update(price=9)
    """

    __slots__ = ("_db", "_sync")

    def __init__(self, database: AsyncDatabase, selection: Selection) -> None:
        self._db = database
        self._sync = selection

    def _selected(self) -> Selection:
        return self._sync

    @property
    def _home(self) -> AsyncDatabase:
        return self._db

    async def update(self, /, *changes: Template, **values: Any) -> int:
        """Change these records, and return how many they are (see
        :meth:`Selection.update`)."""
        return await self._run(self._sync.update, *changes, **values)

    async def delete(self) -> int:
        """Delete these records, and return how many they were (see
        :meth:`Selection.delete`)."""
        return await self._run(self._sync.delete)

    def __repr__(self) -> str:
        return _async_repr(self._sync)


class AsyncGroups:
    """The async counterpart of :class:`Groups`."""

    __slots__ = ("_db", "_sync")

    def __init__(self, database: AsyncDatabase, groups: Groups) -> None:
        self._db = database
        self._sync = groups

    async def _ask(self, ask: Callable[[Groups], T]) -> T:
        groups = self._sync
        coll = groups._selection._collection
        return await self._db._read(coll, lambda coll: ask(groups._on(coll)))

    async def count(self) -> dict[Any, int]:
        """How many records each group has."""
        return await self._ask(Groups.count)

    async def sum(self, field: str) -> dict[Any, Any]:
        """The sum of the numbers in ``field`` (see :meth:`Selection.sum`)."""
        return await self._ask(lambda groups: groups.sum(field))

    async def average(self, field: str) -> dict[Any, Any]:
        """The average of the numbers in ``field`` (see
        :meth:`Selection.average`)."""
        return await self._ask(lambda groups: groups.average(field))

    async def min(self, field: str) -> dict[Any, Any]:
        """The least value of ``field`` (see :meth:`Selection.min`)."""
        return await self._ask(lambda groups: groups.min(field))

    async def max(self, field: str) -> dict[Any, Any]:
        """The greatest value of ``field`` (see :meth:`Selection.max`)."""
        return await self._ask(lambda groups: groups.max(field))

    async def distinct(self, field: str) -> dict[Any, list[Any]]:
        """The different values of ``field`` (see :meth:`Selection.distinct`)."""
        return await self._ask(lambda groups: groups.distinct(field))

    def __repr__(self) -> str:
        return _async_repr(self._sync)


class AsyncChanging[**P, R](Protocol):
    """What ``@db.<collection>.update`` makes of a function here (see
    :class:`~senorita._client._functions.Changing`)."""

    __name__: str
    __wrapped__: Callable[Concatenate[Any, P], Any]

    @overload
    def __call__(
        self, records: Template | Condition | AsyncRecords, /, *args: P.args, **kwargs: P.kwargs
    ) -> Coroutine[Any, Any, int]: ...
    @overload
    def __call__(
        self, key: Any, /, *args: P.args, **kwargs: P.kwargs
    ) -> Coroutine[Any, Any, R]: ...


class AsyncCollection(AsyncRecords):
    """The async counterpart of :class:`Collection`::

    await db.products.add(name="Desk lamp", price=35)
    lamp = await db.products.get("Desk lamp")
    """

    def __init__(self, database: AsyncDatabase, collection: Collection) -> None:
        self._db = database
        self._sync = collection

    def _selected(self) -> Selection:
        return self._sync._selected()

    @property
    def _home(self) -> AsyncDatabase:
        return self._db

    @property
    def name(self) -> str:
        """The collection's name."""
        return self._sync.name

    @property
    def database(self) -> AsyncDatabase:
        """The database that it belongs to."""
        return self._db

    @property
    def full_name(self) -> str:
        """``database.collection``."""
        return self._sync.full_name

    # --- the short words --------------------------------------------------------------

    @overload
    async def add(self, record: Mapping[str, Any] = ..., /, **values: Any) -> Record: ...
    @overload
    async def add(self, records: Iterable[Mapping[str, Any]], /) -> list[Record]: ...
    async def add(self, record: Any = ..., /, **values: Any) -> Record | list[Record]:
        """Add a record, or all records of a list (see :meth:`Collection.add`)."""
        added: Record | list[Record] = await self._run(self._sync.add, record, **values)
        return added

    async def get(self, key: Any = ..., /, **values: Any) -> Record | None:
        """The record with this key, or the first that matches, or ``None`` (see
        :meth:`Collection.get`)."""
        return await self._db._read(self._sync, lambda coll: coll.get(key, **values))

    @overload
    def update(
        self, function: Callable[Concatenate[Any, P], Coroutine[Any, Any, R]], /
    ) -> AsyncChanging[P, R]: ...
    @overload
    def update(self, function: Callable[Concatenate[Any, P], R], /) -> AsyncChanging[P, R]: ...
    @overload
    def update(self, change: Template = ..., /, *changes: Any, **values: Any) -> NoReturn: ...
    def update(self, /, *changes: Any, **values: Any) -> Any:
        """For the line above a function that changes records (see
        :meth:`Collection.update`)::

            @db.products.update
            async def sell(product, pieces):
                product.stock -= pieces
                await db.orders.add(product=product.name, pieces=pieces)


            await sell("Desk lamp", 2)

        A plain ``def`` is for a function that only works with its record. It runs in
        a thread, and is faster. It is called with ``await``, too.
        """
        if len(changes) == 1 and not values and callable(changes[0]):
            return changing(self, changes[0])
        raise every_record(self._sync, "change", "update(...)")

    def rule(self, function: Rule = ..., /) -> Rule:  # type: ignore[assignment]
        """For the line above a function that says whether a record may be stored (see
        :meth:`Collection.rule`). It is a plain ``def`` that runs in a thread, or an
        ``async def`` if it reads other records. That one can await the database, but
        nothing else."""
        return with_rule(self, function)

    def delete(self, /, *what: Any, **values: Any) -> NoReturn:
        """Refused, so that a forgotten ``where()`` cannot delete everything (see
        :meth:`Collection.delete`)."""
        raise every_record(self._sync, "delete", "delete()")

    # --- reads ------------------------------------------------------------------------

    def find(
        self,
        filter: Filter = None,
        projection: Projection = None,
        *,
        sort: Any = None,
        skip: int = 0,
        limit: int = 0,
        hint: str | None = None,
        after: str | None = None,
        timeout: Timeout = None,
    ) -> AsyncCursor:
        """An async cursor over matching records: ``async for record in coll.find(...)``."""
        make = functools.partial(
            self._sync.find,
            filter,
            projection,
            sort=sort,
            skip=skip,
            limit=limit,
            hint=hint,
            after=after,
            timeout=timeout,
        )
        return AsyncCursor(self._db, self._db._cursor(make))

    async def find_one(
        self,
        filter: Filter = None,
        projection: Projection = None,
        *,
        sort: Any = None,
        skip: int = 0,
        hint: str | None = None,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """The first record that ``find()`` would return, or ``None`` (see
        :meth:`Collection.find_one`)."""
        args = (filter, projection, sort, skip, hint, timeout)
        found: dict[str, Any] | None = await self._db._read(
            self._sync, lambda coll: coll._find_one(*args)
        )
        return found

    def aggregate(
        self,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        hint: str | None = None,
        timeout: Timeout = None,
    ) -> AsyncAggregationCursor:
        """Run an aggregation pipeline (see :meth:`Collection.aggregate`):
        ``async for record in coll.aggregate([...])``."""
        make = functools.partial(self._sync.aggregate, pipeline, hint=hint, timeout=timeout)
        return AsyncAggregationCursor(self._db, self._db._cursor(make))

    async def count(self, filter: Filter = None, *, timeout: Timeout = None) -> int:
        """How many records match (see :meth:`Collection.count`)."""
        return await self._db._read(self._sync, lambda coll: coll.count(filter, timeout=timeout))

    async def distinct(
        self, field: str, filter: Filter = None, *, timeout: Timeout = None
    ) -> list[Any]:
        """The distinct values of a field (see :meth:`Collection.distinct`)."""
        return await self._db._read(
            self._sync, lambda coll: coll.distinct(field, filter, timeout=timeout)
        )

    # --- writes -----------------------------------------------------------------------

    async def insert_one(self, record: Mapping[str, Any]) -> InsertOneResult:
        """Insert one record (see :meth:`Collection.insert_one`)."""
        return await self._run(self._sync.insert_one, record)

    async def insert_many(self, records: Iterable[Mapping[str, Any]]) -> InsertManyResult:
        """Insert records, all or none (see :meth:`Collection.insert_many`)."""
        return await self._run(self._sync.insert_many, records)

    async def update_one(
        self,
        filter: Filter,
        update: Update,
        *,
        upsert: bool = False,
        sort: Any = None,
        timeout: Timeout = None,
    ) -> UpdateResult:
        """Change the first record that matches (see :meth:`Collection.update_one`)."""
        return await self._run(
            self._sync.update_one, filter, update, upsert=upsert, sort=sort, timeout=timeout
        )

    async def update_many(
        self,
        filter: Filter,
        update: Update,
        *,
        upsert: bool = False,
        timeout: Timeout = None,
    ) -> UpdateResult:
        """Change every record that matches, in one commit (see
        :meth:`Collection.update_many`)."""
        return await self._run(
            self._sync.update_many, filter, update, upsert=upsert, timeout=timeout
        )

    async def replace_one(
        self,
        filter: Filter,
        replacement: Mapping[str, Any],
        *,
        upsert: bool = False,
        sort: Any = None,
        timeout: Timeout = None,
    ) -> UpdateResult:
        """Replace a whole record, keeping its ``_id`` (see
        :meth:`Collection.replace_one`)."""
        return await self._run(
            self._sync.replace_one, filter, replacement, upsert=upsert, sort=sort, timeout=timeout
        )

    async def delete_one(
        self, filter: Filter, *, sort: Any = None, timeout: Timeout = None
    ) -> DeleteResult:
        """Delete the first record that matches (see :meth:`Collection.delete_one`)."""
        return await self._run(self._sync.delete_one, filter, sort=sort, timeout=timeout)

    async def delete_many(self, filter: Filter, *, timeout: Timeout = None) -> DeleteResult:
        """Delete every record that matches (see :meth:`Collection.delete_many`)."""
        return await self._run(self._sync.delete_many, filter, timeout=timeout)

    async def find_one_and_update(
        self,
        filter: Filter,
        update: Update,
        *,
        projection: Projection = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: ReturnDocument = ReturnDocument.BEFORE,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """Atomically change one record and return it (see
        :meth:`Collection.find_one_and_update`)."""
        return await self._run(
            self._sync.find_one_and_update,
            filter,
            update,
            projection=projection,
            sort=sort,
            upsert=upsert,
            return_document=return_document,
            timeout=timeout,
        )

    async def find_one_and_replace(
        self,
        filter: Filter,
        replacement: Mapping[str, Any],
        *,
        projection: Projection = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: ReturnDocument = ReturnDocument.BEFORE,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """Atomically replace one record and return it (see
        :meth:`Collection.find_one_and_replace`)."""
        return await self._run(
            self._sync.find_one_and_replace,
            filter,
            replacement,
            projection=projection,
            sort=sort,
            upsert=upsert,
            return_document=return_document,
            timeout=timeout,
        )

    async def find_one_and_delete(
        self,
        filter: Filter,
        *,
        projection: Projection = None,
        sort: Any = None,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """Atomically delete one record and return it (see
        :meth:`Collection.find_one_and_delete`)."""
        return await self._run(
            self._sync.find_one_and_delete,
            filter,
            projection=projection,
            sort=sort,
            timeout=timeout,
        )

    # --- indexes and the collection itself ------------------------------------------

    async def create_index(
        self,
        keys: Any,
        *,
        unique: bool = False,
        name: str | None = None,
        expire_after: float | str | None = None,
    ) -> str:
        """Create an index and return its name (see :meth:`Collection.create_index`)."""
        return await self._run(
            self._sync.create_index, keys, unique=unique, name=name, expire_after=expire_after
        )

    async def set_expire_after(self, name: str, expire_after: float | str | None) -> None:
        """Change when records expire (see :meth:`Collection.set_expire_after`)."""
        await self._run(self._sync.set_expire_after, name, expire_after)

    async def drop_index(self, name: str) -> None:
        """Drop the index called ``name``."""
        await self._run(self._sync.drop_index, name)

    async def drop_indexes(self) -> None:
        """Drop every index except the one on ``_id``."""
        await self._run(self._sync.drop_indexes)

    async def list_indexes(self) -> list[dict[str, Any]]:
        """Every index (see :meth:`Collection.list_indexes`)."""
        return await self._run(self._sync.list_indexes)

    async def drop(self) -> bool:
        """Drop the collection with its records and indexes. Returns False if it
        did not exist."""
        return await self._run(self._sync.drop)

    async def truncate(self) -> int:
        """Delete every record but keep the collection. Returns how many were removed."""
        return await self._run(self._sync.truncate)

    async def exists(self) -> bool:
        """Whether the collection exists."""
        return await self._run(self._sync.exists)

    async def rename(self, new_name: str) -> AsyncCollection:
        """Rename within the same database. Returns a handle with the new name."""
        return AsyncCollection(self._db, await self._run(self._sync.rename, new_name))

    async def stats(self) -> dict[str, Any]:
        """The number of records and the bytes they take (see
        :meth:`Collection.stats`)."""
        return await self._run(self._sync.stats)

    # --- NDJSON -----------------------------------------------------------------------

    async def import_ndjson(
        self, source: Any, *, batch_size: int = 1000, mode: str = "insert", start_line: int = 1
    ) -> ImportResult:
        """Insert records from NDJSON (see :meth:`Collection.import_ndjson`)."""
        return await self._run(
            self._sync.import_ndjson,
            source,
            batch_size=batch_size,
            mode=mode,
            start_line=start_line,
        )

    async def export_ndjson(self, target: Any, filter: Filter = None) -> int:
        """Write matching records as NDJSON (see :meth:`Collection.export_ndjson`)."""
        return await self._run(self._sync.export_ndjson, target, filter)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, AsyncCollection) and other._sync == self._sync

    def __hash__(self) -> int:
        return hash(self._sync)

    def __repr__(self) -> str:
        return _async_repr(self._sync)


class Later:
    """Stands for the cursor of a database that is not open yet. To open it can take a
    while, which would hold up the event loop. So what is asked of the cursor is
    noted, and done in a thread when the first record is read."""

    def __init__(self, make: Callable[[], Any]) -> None:
        self._make = make
        self._calls: list[tuple[str, tuple[Any, ...]]] = []

    def made(self) -> Any:
        """The cursor. Call it in a thread."""
        cursor = self._make()
        for name, args in self._calls:
            getattr(cursor, name)(*args)
        return cursor

    def __getattr__(self, name: str) -> Callable[..., None]:  # sort(), limit() and so on
        if name.startswith("_"):
            raise AttributeError(name)
        return lambda *args: self._calls.append((name, args))

    def explain(self) -> Any:
        return self.made().explain()

    def close(self) -> None:
        pass

    def _token_for(self, last: Match | None) -> None:
        pass

    def __repr__(self) -> str:
        return "<Cursor of a database that is not open yet>"


def _look_at(task: asyncio.Task[Any]) -> None:
    """A reader who has left does not ask for the next batch. If there was an error,
    ``asyncio`` would log that nobody has looked at it."""
    if not task.cancelled():
        task.exception()


class _Fetching:
    """What the async cursors share: records come from a sync iterator in
    batches fetched in the thread pool. While the caller works through one
    batch, the next is fetched; at most those two batches are held, and a
    batch of big records ends early (``CHUNK_BYTES``). In a decorated function,
    nothing is fetched ahead: its transaction does one thing at a time. The first
    batch comes without a thread if it can (see ``AsyncDatabase._read``).

    A list is no matter of batches: its records come in as few trips to a thread
    as possible."""

    _sync: Any  #: The sync cursor, or a ``Later``.

    def __init__(self, database: AsyncDatabase) -> None:
        self._db = database
        self._begun = False
        self._buffer: deque[Row] = deque()  # the batch being returned
        # The next one, and the error that came after it. A thread puts them here, so
        # a caller who is cancelled meanwhile does not lose them.
        self._next: list[Row] = []
        self._error: BaseException | None = None
        self._ahead: asyncio.Task[None] | None = None  # is fetching it
        self._size = _FIRST_BATCH
        self._grow = True
        self._whole = False  # all records go into one list, and nothing was read before
        self._done = False  # no fetch after the last one started
        self._closed = False
        self._last: Match | None = None  # the last record returned
        self._busy = False  # a task waits for records
        self._idle: asyncio.Future[None] | None = None  # close() waits for that task

    def _rows(self, n: int, rows: list[Row]) -> bool:
        """Put the next batch into ``rows``, up to ``n`` records or
        ``CHUNK_BYTES``. Returns whether it is the last. Runs in the pool."""
        raise NotImplementedError

    def _found(self) -> Iterator[Doc]:
        """The sync iterator, for a list. Runs in the pool."""
        raise NotImplementedError

    def _place(self) -> Match | None:
        """The last record that the sync iterator gave."""
        return None

    def _pause_sync(self) -> None:
        raise NotImplementedError

    def _close_sync(self) -> None:
        raise NotImplementedError

    # --- in a thread ------------------------------------------------------------------

    def _fetch(self, n: int) -> None:
        """Get the next batch."""
        rows: list[Row] = []
        try:
            done = self._rows(n, rows)
        except BaseException as error:
            self._error, done = error, True  # as a sync cursor ends after an error
        self._next, self._done = rows, done

    def _collect(self, most: int | None) -> list[Doc]:
        """The next records for a list, up to ``most``: all that there are, or as many
        as a thread gets in ``_TRIP``. Then those who wait have their turn, and a
        caller who was cancelled ends."""
        docs: list[Doc] = []
        end = monotonic() + _TRIP
        try:
            found = self._found()
            while most is None or len(docs) < most:
                some = _LOOK if most is None else min(_LOOK, most - len(docs))
                part = list(itertools.islice(found, some))
                docs += part
                if len(part) < some:
                    self._done = True
                    return docs
                if monotonic() > end:
                    break
            self._pause_sync()
        except BaseException as error:
            self._error, self._done = error, True
        return docs

    # --- on the event loop ------------------------------------------------------------

    async def _begin(self, most: int | None = None) -> bool:
        """Get the first batch without a thread, if nothing was read yet: up to
        ``most`` records. ``False``: that needs a thread."""
        if self._begun:
            return False
        self._begun = True
        own = self._sync
        quick = None if isinstance(own, Later) else self._db._quick(own._collection)
        if quick is not None:
            size = min(self._size, _FIRST_BATCH, most or _FIRST_BATCH)
            try:
                await self._db._runner.at_once(self._fetch_at_once, own, quick, size)
                return True
            except NotAtOnce:
                own._budget.stats = None  # it did nothing
        return False

    def _fetch_at_once(self, own: Any, quick: Collection, n: int) -> None:
        cursor = own._on(quick)
        rows: list[Row] = []
        self._sync = cursor
        try:
            done = self._rows(n, rows)
        except NotAtOnce:
            self._sync = own
            raise
        except Exception as error:
            self._error, done = error, True
        own._collection._key = quick._key
        # The rest is for threads, which read on from the same snapshot.
        cursor._move_to(own._collection)
        self._next, self._done = rows, done
        self._sized()

    def _sized(self) -> int:
        """How many records the next batch has. The one after it has more."""
        n = self._size
        if self._grow:
            self._size = min(n * 2, _MAX_BATCH)
        return n

    def _trip(self) -> Coroutine[Any, Any, None]:
        """To a thread that gets the next batch, for whoever asks now."""
        return self._db._runner.run(on_behalf, identity(), self._fetch, self._sized())

    def _enter(self) -> None:
        if self._busy:
            raise InvalidOperation(
                "a cursor belongs to one task, and another one is reading from it"
            )
        self._busy = True

    def _leave(self) -> None:
        self._busy = False
        if self._idle is not None and not self._idle.done():
            self._idle.set_result(None)

    async def _fill(self, on: bool = True) -> bool:
        """Get the next batch into the buffer, and with ``on`` begin to fetch the one
        after it. ``False``: there are no more records."""
        self._enter()
        try:
            if self._ahead is not None:
                await settle(self._ahead)
                self._ahead = None
            elif not self._next and not self._done and not await self._begin():
                await self._trip()  # not in a task of its own, which takes longer
        except asyncio.CancelledError:
            raise  # what was fetched stays here for the next call
        except BaseException:  # the cluster was closed before a thread had its turn
            self._ahead, self._done = None, True
            raise
        finally:
            self._leave()
        if self._closed:
            return False
        rows, self._next = self._next, []
        if not rows:
            self._raise()
            return False
        self._buffer.extend(rows)
        if on and not self._done and running.get() is None:
            self._ahead = asyncio.ensure_future(self._trip())  # while the caller works
            self._ahead.add_done_callback(_look_at)
        return True

    def _raise(self) -> None:
        """The error that ended the records, if there was one: once."""
        error, self._error = self._error, None
        if error is not None:
            raise error

    async def _list(self, length: int | None) -> list[Doc]:
        """``to_list()``."""
        count = None if length is None else _positive_arg("length", length)
        self._whole = count is None and not self._begun
        docs: list[Doc] = []
        while count is None or len(docs) < count:
            if self._buffer or self._next or self._ahead is not None:  # read by a loop before
                if self._buffer or await self._fill(on=False):
                    doc, self._last = self._buffer.popleft()
                    docs.append(doc)
                continue
            if self._done:
                self._raise()
                break
            self._enter()
            try:
                more = None if count is None else count - len(docs)
                if await self._begin(more):
                    continue
                found = await self._db._runner.run(self._collect, more)
            finally:
                self._leave()
            if found:
                docs += found
                self._last = self._place()
        return docs

    async def __anext__(self) -> Doc:
        if not self._buffer and not await self._fill():
            raise StopAsyncIteration
        doc, self._last = self._buffer.popleft()
        return doc

    async def close(self) -> None:
        """Stop the cursor and release its snapshot. Waits for a fetch in
        flight; its records are dropped."""
        self._closed = self._done = True
        try:
            if self._busy:
                self._idle = asyncio.get_running_loop().create_future()
                await settle(self._idle)
            task, self._ahead = self._ahead, None
            if task is not None:
                with contextlib.suppress(Exception):
                    await settle(task)
        finally:
            self._buffer.clear()
            self._next, self._error = [], None
            self._done = True
            self._close_sync()  # quick: nothing is fetching now

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()


class AsyncCursor(_Fetching):
    """Iterates over matching records: the async counterpart of :class:`Cursor`.

    ``async for record in cursor``. Records are fetched in batches off the
    event loop (64 at first, doubling up to 1024; ``batch_size`` fixes the
    size), and the next batch is fetched while the caller works through the
    current one. ``last_token`` marks the last record *returned*.
    """

    def __init__(self, database: AsyncDatabase, cursor: Cursor) -> None:
        super().__init__(database)
        self._sync: Cursor = cursor

    def sort(self, key_or_list: Any, direction: int | None = None) -> Self:
        """Set the order (see :meth:`Cursor.sort`)."""
        self._sync.sort(key_or_list, direction)
        return self

    def skip(self, count: int) -> Self:
        """Leave out the first ``count`` records. For paging, :meth:`after` is faster."""
        self._sync.skip(count)
        return self

    def limit(self, count: int) -> Self:
        """Return at most ``count`` records; 0 means no limit."""
        self._sync.limit(count)
        return self

    def hint(self, index: str) -> Self:
        """Force a plan: an index name, ``"_id_"`` or ``"$natural"`` (full scan)."""
        self._sync.hint(index)
        return self

    def after(self, token: str) -> Self:
        """Continue after the position a previous page's ``last_token`` marks."""
        self._sync.after(token)
        return self

    def batch_size(self, count: int) -> Self:
        """Records fetched per trip to the thread pool, and read from the
        engine at a time (default: 64, doubling up to 1024)."""
        count = _positive_arg("batch_size", count)
        self._sync.batch_size(count)  # which refuses once a record was read
        self._size, self._grow = count, False
        return self

    @property
    def last_token(self) -> str | None:
        """Token for the next page: the position of the last record returned."""
        return self._sync._token_for(self._last)

    async def explain(self) -> Explain:
        """Run the query and report the plan and the work it did. Does not consume this cursor."""
        return await self._db._run(lambda: self._sync.explain())

    async def to_list(self, length: int | None = None) -> list[Doc]:
        """The records not read yet. With ``length``, at most that many, and
        the cursor stays open for the rest."""
        return await self._list(length)

    def __aiter__(self) -> Self:
        return self

    def __repr__(self) -> str:
        return _async_repr(self._sync)

    def _made(self) -> Cursor:
        if isinstance(self._sync, Later):
            self._sync = self._sync.made()
        return self._sync

    def _found(self) -> Iterator[Doc]:
        return self._made()._resume()

    def _lists(self, first: int) -> Iterator[list[Doc]] | None:
        """The records in lists (``Cursor._in_lists``), if all of them go into one."""
        cursor = self._made()
        return cursor._in_lists(first) if self._whole else None

    def _collect(self, most: int | None) -> list[Doc]:
        docs: list[Doc] = []
        try:
            lists = self._lists(_FIRST_BATCH)
            if lists is None:
                return super()._collect(most)
            end = monotonic() + _TRIP
            for some in lists:
                docs += some
                if monotonic() > end:
                    self._pause_sync()
                    return docs
            self._done = True
        except BaseException as error:
            self._error, self._done = error, True
        return docs

    def _rows(self, n: int, rows: list[Row]) -> bool:
        lists, cursor = self._lists(n), self._sync
        if lists is not None:
            for *others, last in lists:
                rows += zip(others, itertools.repeat(None))  # nobody asks where they are
                rows.append((last, cursor._last))
                if len(rows) >= n:
                    cursor._pause()
                    return False
            return True
        found, size = self._found(), 0
        for doc in found:
            rows.append((doc, cursor._last))
            size += cursor._last_size
            if len(rows) >= n or size >= CHUNK_BYTES:
                cursor._pause()
                return False
        return True

    def _place(self) -> Match | None:
        return self._sync._last

    def _pause_sync(self) -> None:
        self._sync._pause()

    def _close_sync(self) -> None:
        self._sync.close()


class AsyncAggregationCursor(_Fetching):
    """Iterates over a pipeline's output: the async counterpart of
    :class:`AggregationCursor`, fetching in batches like :class:`AsyncCursor`."""

    def __init__(self, database: AsyncDatabase, cursor: AggregationCursor) -> None:
        super().__init__(database)
        self._sync: AggregationCursor = cursor

    def batch_size(self, count: int) -> Self:
        """Records fetched per trip to the thread pool, and read from the
        engine at a time (default: 64, doubling up to 1024)."""
        count = _positive_arg("batch_size", count)
        self._sync.batch_size(count)  # which refuses once a record was read
        self._size, self._grow = count, False
        return self

    async def explain(self) -> dict[str, Any]:
        """The plan of the pushed-down find() and the stages that follow it."""
        return await self._db._run(lambda: self._sync.explain())

    async def to_list(self, length: int | None = None) -> list[Doc]:
        """The records not read yet. With ``length``, at most that many, and
        the cursor stays open for the rest."""
        return await self._list(length)

    def __aiter__(self) -> Self:
        return self

    def _found(self) -> Iterator[Doc]:
        if isinstance(self._sync, Later):
            self._sync = self._sync.made()
        return self._sync._resume()

    def _rows(self, n: int, rows: list[Row]) -> bool:
        size = 0
        for doc in self._found():
            rows.append((doc, None))
            size += size_of(doc)
            if len(rows) >= n or size >= CHUNK_BYTES:
                self._sync._pause()
                return False
        return True

    def _pause_sync(self) -> None:
        self._sync._pause()

    def _close_sync(self) -> None:
        self._sync.close()


class AsyncTransaction:
    """A transaction for ``asyncio``: the async counterpart of :class:`Transaction`.

    ``async with cluster.transaction() as txn:`` commits when the block ends,
    unless you have called ``rollback()`` in it, and rolls back if it raises,
    cancellation included, unless the commit has started: a started commit
    completes, and a cancellation is delivered after it.
    ``txn = await cluster.transaction()`` starts one without a block. Its
    operations run one at a time; using it from two tasks at once raises
    ``InvalidOperation``.
    """

    def __init__(self, cluster: AsyncCluster) -> None:
        self._cluster = cluster
        self._sync: Transaction | None = None

    @property
    def cluster(self) -> AsyncCluster:
        """The cluster that it belongs to."""
        return self._cluster

    @property
    def active(self) -> bool:
        """True once started, until the transaction commits or rolls back."""
        return self._sync is not None and self._sync.active

    def database(self, name: str) -> AsyncDatabase:
        """A handle to a database whose operations run in this transaction."""
        return AsyncDatabase(self._cluster, self._started().database(name))

    def __getitem__(self, name: str) -> AsyncDatabase:
        return self.database(name)

    async def list_databases(self) -> list[str]:
        """The names of the databases, as the transaction sees them."""
        return await self._cluster._run(self._started().list_databases)

    async def commit(self) -> None:
        """Apply every write atomically (see :meth:`Transaction.commit`).
        Once started, the commit completes even if the caller is cancelled."""
        await self._cluster._run(self._started().commit)

    async def rollback(self) -> None:
        """Discard every write. Does nothing if the transaction is over."""
        if self._sync is not None:
            self._sync.rollback()  # in-memory work: runs inline

    async def _start(self) -> Self:
        if self._sync is None:
            self._sync = await self._cluster._run(self._cluster.sync.transaction)
        return self

    def __await__(self) -> Generator[Any, None, Self]:
        return self._start().__await__()

    async def __aenter__(self) -> Self:
        return await self._start()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            await self.rollback()
        elif not self._started()._ended:
            await self.commit()

    def __repr__(self) -> str:
        if self._sync is None:
            return "<AsyncTransaction not started>"
        return _async_repr(self._sync)

    def _started(self) -> Transaction:
        if self._sync is None:
            raise InvalidOperation(
                "the transaction has not started: use `async with cluster.transaction() "
                "as txn:` or `txn = await cluster.transaction()`"
            )
        return self._sync
