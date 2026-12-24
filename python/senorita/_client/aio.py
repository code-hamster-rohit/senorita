"""The asyncio API (plan 8.8; M3 design 7.5).

``senorita.open_async()`` opens a cluster for use from ``asyncio``. The async
classes mirror the sync ones method for method. Every method that may touch
the storage engine or a file is a coroutine that runs the sync implementation
in the cluster's own thread pool, so the event loop is never blocked; the
engine releases the GIL for real work, so those threads run in parallel.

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
* **Backpressure:** at most ``max_concurrent_ops`` operations of one cluster
  run or wait for a thread at once; more callers wait their turn.
* An ``AsyncCluster`` belongs to the event loop it was opened in.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import contextvars
import functools
import inspect
import os
import queue
import threading
import weakref
from collections import deque
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Mapping,
    Sequence,
)
from types import TracebackType
from typing import Any, NoReturn, Self, TypeVar, cast, overload

from .._config import Config
from .._query import Condition
from .._query.builder import Descending, Field
from .._query.limits import size_of
from .._query.text import Template
from ..errors import InvalidOperation, ValidationError, WriteConflict
from ..storage import CHUNK_BYTES
from . import migrations as _migrations
from ._ndjson import ImportResult
from ._paging import Position
from ._planner import Explain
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
from .transaction import Transaction, _backoff_delay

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
Doc = dict[str, Any]
Row = tuple[Doc, Position | None]

#: Records an async cursor fetches per trip to the thread pool: few at first,
#: so a query that stops early reads little, then more.
_FIRST_BATCH = 64
_MAX_BATCH = 1024


def _threads() -> int:
    """Threads per cluster: the standard library's default for a thread pool."""
    return min(32, (os.cpu_count() or 1) + 4)


def _async_repr(sync: object) -> str:
    """The sync object's repr, marked async: ``<Database 'shop'>`` becomes
    ``<AsyncDatabase 'shop'>``."""
    return f"<Async{repr(sync).removeprefix('<')}"


async def _settle[R](future: asyncio.Future[R]) -> R:
    """The result of work running elsewhere: a thread, or a task.

    If the caller is cancelled meanwhile, the work cannot be stopped midway,
    so wait until it has finished and only then let the cancellation through.
    When ``CancelledError`` reaches the caller, nothing still runs on its
    behalf: a commit has happened or failed, a cursor is not mid-fetch.
    """
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        while not future.done():
            with contextlib.suppress(BaseException):  # cancelled again, or the work failed
                await asyncio.shield(future)
        if not future.cancelled():
            future.exception()  # retrieved, so asyncio does not warn about it
        raise


class _Call:
    """One call that a runner's thread makes for an event loop."""

    __slots__ = ("after", "error", "finished", "fn", "future", "inbox", "result")

    def __init__(self, fn: Callable[[], Any], inbox: _Inbox) -> None:
        self.fn: Callable[[], Any] | None = fn
        self.inbox = inbox
        self.future: asyncio.Future[Any] = inbox.loop.create_future()
        self.result: Any = None
        self.error: BaseException | None = None
        #: Set on the loop once the thread is done with the call.
        self.finished = False
        #: Waits for that, after the caller was cancelled.
        self.after: asyncio.Future[None] | None = None


class _Inbox:
    """The calls finished for one event loop. The loop takes all of them
    each time it is woken, so under load many calls share one wakeup."""

    __slots__ = ("calls", "lock", "loop", "woken")

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.lock = threading.Lock()
        self.calls: list[_Call] = []
        self.woken = False  # the loop was asked to take the calls

    def put(self, call: _Call) -> None:
        """From a runner's thread: hand over a finished call."""
        with self.lock:
            self.calls.append(call)
            if self.woken:
                return
            self.woken = True
        with contextlib.suppress(RuntimeError):  # the loop is closed: nobody waits
            self.loop.call_soon_threadsafe(self.take)

    def take(self) -> None:
        """On the loop: give the finished calls their outcome."""
        with self.lock:
            calls, self.calls = self.calls, []
            self.woken = False
        for call in calls:
            call.finished = True
            future = call.future
            if not future.done():
                error = call.error
                if error is None:
                    future.set_result(call.result)
                elif isinstance(error, StopIteration):  # a future refuses it
                    # As Python does for generators (PEP 479). Not its repr:
                    # that would show the value it carries.
                    wrapped = RuntimeError("the call raised StopIteration")
                    wrapped.__cause__ = error
                    future.set_exception(wrapped)
                else:
                    future.set_exception(error)
            if call.after is not None and not call.after.done():
                call.after.set_result(None)


#: Runners whose threads may still run, for the end of the interpreter.
_RUNNERS: weakref.WeakSet[_Runner] = weakref.WeakSet()


@atexit.register
def _stop_runners() -> None:
    """At exit, let every runner finish the calls it was given, as a
    ``ThreadPoolExecutor`` would: its threads are daemons, so nothing else
    waits for them."""
    for runner in list(_RUNNERS):
        runner.shutdown()
        runner.join()


class _Runner:
    """Runs one cluster's blocking calls off the event loop (M6 design, step 6).

    Its threads take calls from a queue and hand each result straight to the
    event loop's future: no ``concurrent.futures`` future, no chain of
    callbacks, no ``asyncio.shield``. A call costs two thread wakeups at
    most, and the results of calls that finish together share one.
    """

    def __init__(self) -> None:
        self._size = _threads()
        self._work: queue.SimpleQueue[_Call | None] = queue.SimpleQueue()
        self._threads: list[threading.Thread] = []
        self._inboxes: dict[asyncio.AbstractEventLoop, _Inbox] = {}
        self._slots: asyncio.Semaphore | None = None
        self._closed = False
        self._start_thread()  # the first: it starts the others (start_threads)
        _RUNNERS.add(self)

    def limit(self, ops: int) -> None:
        """At most ``ops`` operations run or wait for a thread at once."""
        self._slots = asyncio.Semaphore(ops)

    def _start_thread(self) -> None:
        name = f"senorita_{len(self._threads)}"
        thread = threading.Thread(target=self._serve, name=name, daemon=True)
        thread.start()
        self._threads.append(thread)

    def start_threads(self) -> None:
        """Start the rest of the threads. Call it once, from the first
        thread, while it is the only one.

        The caller of ``Thread.start()`` waits until the new thread runs.
        From the event loop, on a busy machine, that wait has taken over
        100 ms (a scheduler time slice), so every thread but the first
        starts here, off the loop, at open.
        """
        while len(self._threads) < self._size:
            self._start_thread()

    def _serve(self) -> None:
        """A thread: make calls until the runner shuts down."""
        while (call := self._work.get()) is not None:
            fn, call.fn = call.fn, None
            assert fn is not None
            try:
                call.result = fn()
            except BaseException as exc:
                call.error = exc
            del fn
            call.inbox.put(call)

    def _inbox(self, loop: asyncio.AbstractEventLoop) -> _Inbox:
        inbox = self._inboxes.get(loop)
        if inbox is None:
            inbox = self._inboxes[loop] = _Inbox(loop)
        return inbox

    async def run(self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        if self._closed:
            raise InvalidOperation("cluster is closed")
        # With the caller's context variables, such as senorita.request_id.
        call = _Call(
            functools.partial(contextvars.copy_context().run, fn, *args, **kwargs),
            self._inbox(asyncio.get_running_loop()),
        )
        if self._slots is None:  # while the cluster opens
            return await self._make(call)  # type: ignore[no-any-return]
        async with self._slots:
            return await self._make(call)  # type: ignore[no-any-return]

    async def _make(self, call: _Call) -> Any:
        """Have a thread make ``call``, and wait for it.

        If the caller is cancelled meanwhile, the call cannot be stopped
        midway, so wait until its thread is done with it and only then let
        the cancellation through. When ``CancelledError`` reaches the caller,
        nothing still runs on its behalf: a commit has happened or failed, a
        cursor is not mid-fetch.
        """
        if self._closed:  # closed while the caller waited for a slot
            raise InvalidOperation("cluster is closed")
        self._work.put(call)
        try:
            return await call.future
        except asyncio.CancelledError:
            while not call.finished:
                call.after = call.inbox.loop.create_future()
                with contextlib.suppress(asyncio.CancelledError):  # cancelled again
                    await call.after
            raise

    def shutdown(self) -> None:
        """Take no more calls. Those given already are made first."""
        if not self._closed:
            self._closed = True
            for _ in self._threads:
                self._work.put(None)

    def join(self) -> None:
        """Wait until the threads have made every call given (after ``shutdown``)."""
        current = threading.current_thread()
        for thread in self._threads:
            if thread is not current:
                thread.join()


def open_async(
    path: str | os.PathLike[str] | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **overrides: Any,
) -> _Opening:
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
    return _Opening(opener)


class _Opening:
    """What :func:`open_async` returns: awaitable, and an async context manager."""

    def __init__(self, opener: Callable[[], Cluster]) -> None:
        self._opener = opener
        self._cluster: AsyncCluster | None = None

    async def _open(self) -> AsyncCluster:
        runner = _Runner()
        try:
            cluster = await runner.run(self._open_in_pool, runner)
        except BaseException:
            runner.shutdown()
            raise
        runner.limit(cluster.config.max_concurrent_ops)
        return AsyncCluster(cluster, runner)

    def _open_in_pool(self, runner: _Runner) -> Cluster:
        cluster = self._opener()
        try:
            runner.start_threads()
        except BaseException:
            cluster.close()
            raise
        return cluster

    def __await__(self) -> Generator[Any, None, AsyncCluster]:
        return self._open().__await__()

    async def __aenter__(self) -> AsyncCluster:
        self._cluster = await self._open()
        return self._cluster

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._cluster is not None:
            await self._cluster.close()


class AsyncCluster:
    """A cluster for ``asyncio``: the async counterpart of :class:`Cluster`.

    Open one with :func:`open_async`. Share it between tasks; it belongs to
    the event loop it was opened in. ``sync`` is the underlying
    :class:`Cluster`, for code that runs in threads.
    """

    def __init__(self, cluster: Cluster, runner: _Runner) -> None:
        self._sync = cluster
        self._runner = runner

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
        backoff); then the conflict is raised. Any other exception rolls back
        and propagates at once.
        """
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValidationError("max_retries must be a non-negative int")
        attempt = 0
        while True:
            try:
                async with self.transaction() as txn:
                    return await fn(txn, *args, **kwargs)
            except WriteConflict:
                if attempt >= max_retries:
                    raise
            attempt += 1
            await asyncio.sleep(_backoff_delay(attempt))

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
        if not self._sync.closed:
            await self._run(self._sync.close)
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
        while not await self._cluster._run(self._sync._step):
            await asyncio.sleep(PAUSE)

    def __repr__(self) -> str:
        return _async_repr(self._sync)


class AsyncDatabase:
    """The async counterpart of :class:`Database`."""

    def __init__(self, cluster: AsyncCluster, database: Database) -> None:
        self._cluster = cluster
        self._sync = database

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
        return AsyncDatabase(self._cluster, await self._run(self._sync.rename, new_name))

    async def migrate(self, migrations: Sequence[Migration]) -> list[AppliedMigration]:
        """Apply the ``migrations`` that this database has not had yet (see
        :meth:`Database.migrate`).

        An ``up`` that is an ``async def`` gets an :class:`AsyncDatabase`. Any
        other gets a :class:`Database` and runs in a thread, so both APIs can
        share a list.
        """
        loop = asyncio.get_running_loop()

        def call(up: Callable[[Any], Any], database: Database) -> Any:
            if not inspect.iscoroutinefunction(up):
                return up(database)
            work = up(AsyncDatabase(self._cluster, database))
            return asyncio.run_coroutine_threadsafe(work, loop).result()

        # Not in the cluster's threads: the operations of an async ``up`` need
        # those, while this one only waits.
        run = asyncio.to_thread(_migrations.migrate, self._sync, migrations, call)
        return await _settle(asyncio.ensure_future(run))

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
        return await self._cluster._runner.run(fn, *args, **kwargs)


class AsyncRecords:
    """What an async collection and an :class:`AsyncSelection` have in common.
    The words that only say which records are meant need no ``await``."""

    __slots__ = ()

    def _selected(self) -> Selection:
        raise NotImplementedError

    @property
    def _runner(self) -> _Runner:
        raise NotImplementedError

    async def _run(self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        return await self._runner.run(fn, *args, **kwargs)

    # --- which records ----------------------------------------------------------------

    def where(self, /, *conditions: Template | Condition, **values: Any) -> AsyncSelection:
        """The records that match (see :meth:`Collection.where`)."""
        return AsyncSelection(self._runner, self._selected().where(*conditions, **values))

    def all(self) -> AsyncSelection:
        """Every record. Only ``update()`` and ``delete()`` need it (see
        :meth:`Collection.all`)."""
        return AsyncSelection(self._runner, self._selected().all())

    def sort(self, /, *fields: str | Field | Descending) -> AsyncSelection:
        """In the order of a field: ``sort("price")``, or ``sort("-price")`` for the
        highest first."""
        return AsyncSelection(self._runner, self._selected().sort(*fields))

    def limit(self, count: int) -> AsyncSelection:
        """At most ``count`` records."""
        return AsyncSelection(self._runner, self._selected().limit(count))

    def skip(self, count: int) -> AsyncSelection:
        """Without the first ``count`` records."""
        return AsyncSelection(self._runner, self._selected().skip(count))

    def only(self, /, *fields: str) -> AsyncSelection:
        """Records with nothing but these fields: ``only("name", "price")``."""
        return AsyncSelection(self._runner, self._selected().only(*fields))

    # --- the records ------------------------------------------------------------------

    def __aiter__(self) -> AsyncIterator[Record]:
        cursor = AsyncCursor(self._runner, self._selected()._cursor())
        return cast("AsyncIterator[Record]", cursor)

    def __bool__(self) -> NoReturn:
        # It would always be true, because the answer has to be awaited.
        raise TypeError("to ask whether there is a record, write: if await ....first()")

    async def first(self) -> Record | None:
        """The first record, or ``None`` if there is none."""
        return await self._run(self._selected().first)

    async def show(self, count: int = 20) -> None:
        """Print the first ``count`` records as a table, and how many more there
        are."""
        return await self._run(self._selected().show, count)

    # --- numbers ----------------------------------------------------------------------

    async def count(self) -> int:
        """How many records there are."""
        return await self._run(self._selected().count)

    async def sum(self, field: str) -> Any:
        """The sum of the numbers in ``field`` (see :meth:`Selection.sum`)."""
        return await self._run(self._selected().sum, field)

    async def average(self, field: str) -> Any:
        """The average of the numbers in ``field`` (see
        :meth:`Selection.average`)."""
        return await self._run(self._selected().average, field)

    async def min(self, field: str) -> Any:
        """The least value of ``field`` (see :meth:`Selection.min`)."""
        return await self._run(self._selected().min, field)

    async def max(self, field: str) -> Any:
        """The greatest value of ``field`` (see :meth:`Selection.max`)."""
        return await self._run(self._selected().max, field)

    async def distinct(self, field: str) -> list[Any]:
        """The different values of ``field`` (see :meth:`Selection.distinct`)."""
        return await self._run(self._selected().distinct, field)

    def group(self, /, *fields: str) -> AsyncGroups:
        """The records by the value of a field:
        ``await db.orders.group("product").sum("pieces")`` (see
        :meth:`Selection.group`)."""
        return AsyncGroups(self._runner, self._selected().group(*fields))


class AsyncSelection(AsyncRecords):
    """The async counterpart of :class:`Selection`::

    async for product in db.products.where(t"price < 100").sort("price"):
        print(product.name, product.price)
    await db.products.where(name="Mug").update(price=9)
    """

    __slots__ = ("_pool", "_sync")

    def __init__(self, runner: _Runner, selection: Selection) -> None:
        self._pool = runner
        self._sync = selection

    def _selected(self) -> Selection:
        return self._sync

    @property
    def _runner(self) -> _Runner:
        return self._pool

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

    __slots__ = ("_pool", "_sync")

    def __init__(self, runner: _Runner, groups: Groups) -> None:
        self._pool = runner
        self._sync = groups

    async def count(self) -> dict[Any, int]:
        """How many records each group has."""
        return await self._pool.run(self._sync.count)

    async def sum(self, field: str) -> dict[Any, Any]:
        """The sum of the numbers in ``field`` (see :meth:`Selection.sum`)."""
        return await self._pool.run(self._sync.sum, field)

    async def average(self, field: str) -> dict[Any, Any]:
        """The average of the numbers in ``field`` (see
        :meth:`Selection.average`)."""
        return await self._pool.run(self._sync.average, field)

    async def min(self, field: str) -> dict[Any, Any]:
        """The least value of ``field`` (see :meth:`Selection.min`)."""
        return await self._pool.run(self._sync.min, field)

    async def max(self, field: str) -> dict[Any, Any]:
        """The greatest value of ``field`` (see :meth:`Selection.max`)."""
        return await self._pool.run(self._sync.max, field)

    async def distinct(self, field: str) -> dict[Any, list[Any]]:
        """The different values of ``field`` (see :meth:`Selection.distinct`)."""
        return await self._pool.run(self._sync.distinct, field)

    def __repr__(self) -> str:
        return _async_repr(self._sync)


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
        return await self._run(self._sync.get, key, **values)

    def update(self, /, *changes: Any, **values: Any) -> NoReturn:
        """Refused, so that a forgotten ``where()`` cannot change everything (see
        :meth:`Collection.update`)."""
        raise every_record(self._sync, "change", "update(...)")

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
        cursor = self._sync.find(
            filter,
            projection,
            sort=sort,
            skip=skip,
            limit=limit,
            hint=hint,
            after=after,
            timeout=timeout,
        )
        return AsyncCursor(self._runner, cursor)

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
        return await self._run(
            self._sync.find_one,
            filter,
            projection,
            sort=sort,
            skip=skip,
            hint=hint,
            timeout=timeout,
        )

    def aggregate(
        self,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        hint: str | None = None,
        timeout: Timeout = None,
    ) -> AsyncAggregationCursor:
        """Run an aggregation pipeline (see :meth:`Collection.aggregate`):
        ``async for record in coll.aggregate([...])``."""
        cursor = self._sync.aggregate(pipeline, hint=hint, timeout=timeout)
        return AsyncAggregationCursor(self._runner, cursor)

    async def count(self, filter: Filter = None, *, timeout: Timeout = None) -> int:
        """How many records match (see :meth:`Collection.count`)."""
        return await self._run(self._sync.count, filter, timeout=timeout)

    async def distinct(
        self, field: str, filter: Filter = None, *, timeout: Timeout = None
    ) -> list[Any]:
        """The distinct values of a field (see :meth:`Collection.distinct`)."""
        return await self._run(self._sync.distinct, field, filter, timeout=timeout)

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

    @property
    def _runner(self) -> _Runner:
        return self._db.cluster._runner


class _Fetching:
    """What the async cursors share: records come from a sync iterator in
    batches fetched in the thread pool. While the caller works through one
    batch, the next is fetched; at most those two batches are held, and a
    batch of big records ends early (``CHUNK_BYTES``)."""

    def __init__(self, runner: _Runner) -> None:
        self._runner = runner
        self._buffer: deque[Row] = deque()  # the batch being returned
        self._ahead: asyncio.Task[list[Row]] | None = None  # the next one
        self._size = _FIRST_BATCH
        self._grow = True
        self._started = False
        self._done = False  # no fetch after the last one started
        self._position: Position | None = None  # of the last record returned

    def _rows(self, n: int) -> tuple[list[Row], bool]:
        """The next batch, up to ``n`` records or ``CHUNK_BYTES``, and whether
        it is the last. Runs in the pool."""
        raise NotImplementedError

    def _close_sync(self) -> None:
        raise NotImplementedError

    def _set_batch_size(self, count: int) -> None:
        if self._started:
            raise InvalidOperation("cannot change a cursor after iteration has started")
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ValidationError("batch_size must be a positive int")
        self._size = count
        self._grow = False

    async def _fetch(self, n: int) -> list[Row]:
        rows, last = await self._runner.run(self._rows, n)
        if last:
            self._done = True
        return rows

    def _start_fetch(self) -> asyncio.Task[list[Row]]:
        self._started = True
        n = self._size
        if self._grow:
            self._size = min(n * 2, _MAX_BATCH)
        return asyncio.ensure_future(self._fetch(n))

    async def _next_row(self) -> Doc:
        if not self._buffer:
            if self._ahead is None:
                if self._done:
                    raise StopAsyncIteration
                self._ahead = self._start_fetch()
            task = self._ahead
            try:
                rows = await _settle(task)
            except asyncio.CancelledError:
                raise  # the finished fetch keeps its records for the next call
            except BaseException:
                self._ahead = None
                self._done = True  # as a sync cursor ends after an error
                raise
            self._ahead = None
            self._buffer.extend(rows)
            if not self._done:
                self._ahead = self._start_fetch()  # the next batch, while the caller works
            if not self._buffer:
                raise StopAsyncIteration
        doc, self._position = self._buffer.popleft()
        return doc

    async def close(self) -> None:
        """Stop the cursor and release its snapshot. Waits for a fetch in
        flight; its records are dropped."""
        task, self._ahead = self._ahead, None
        try:
            if task is not None:
                with contextlib.suppress(Exception):
                    await _settle(task)
        finally:
            self._buffer.clear()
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


async def _to_list(cursor: AsyncIterator[Doc], length: int | None) -> list[Doc]:
    """``to_list()`` of the async cursors."""
    if length is None:
        return [doc async for doc in cursor]
    count = _positive_arg("length", length)
    out: list[Doc] = []
    async for doc in cursor:
        out.append(doc)
        if len(out) == count:
            break  # the cursor is its own iterator: breaking leaves it open
    return out


class AsyncCursor(_Fetching):
    """Iterates over matching records: the async counterpart of :class:`Cursor`.

    ``async for record in cursor``. Records are fetched in batches off the
    event loop (64 at first, doubling up to 1024; ``batch_size`` fixes the
    size), and the next batch is fetched while the caller works through the
    current one. ``last_token`` marks the last record *returned*.
    """

    def __init__(self, runner: _Runner, cursor: Cursor) -> None:
        super().__init__(runner)
        self._sync = cursor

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
        self._set_batch_size(count)
        self._sync.batch_size(count)
        return self

    @property
    def last_token(self) -> str | None:
        """Token for the next page: the position of the last record returned."""
        return self._sync._token_for(self._position)

    async def explain(self) -> Explain:
        """Run the query and report the plan and the work it did. Does not consume this cursor."""
        return await self._runner.run(self._sync.explain)

    async def to_list(self, length: int | None = None) -> list[Doc]:
        """The records not read yet. With ``length``, at most that many, and
        the cursor stays open for the rest."""
        return await _to_list(self, length)

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Doc:
        return await self._next_row()

    def __repr__(self) -> str:
        return _async_repr(self._sync)

    def _rows(self, n: int) -> tuple[list[Row], bool]:
        cursor = self._sync
        rows: list[Row] = []
        size = 0
        for doc in cursor._resume():
            rows.append((doc, cursor._last))
            size += cursor._last_size
            if len(rows) >= n or size >= CHUNK_BYTES:
                cursor._pause()
                return rows, False
        return rows, True

    def _close_sync(self) -> None:
        self._sync.close()


class AsyncAggregationCursor(_Fetching):
    """Iterates over a pipeline's output: the async counterpart of
    :class:`AggregationCursor`, fetching in batches like :class:`AsyncCursor`."""

    def __init__(self, runner: _Runner, cursor: AggregationCursor) -> None:
        super().__init__(runner)
        self._sync = cursor

    def batch_size(self, count: int) -> Self:
        """Records fetched per trip to the thread pool, and read from the
        engine at a time (default: 64, doubling up to 1024)."""
        self._set_batch_size(count)
        self._sync.batch_size(count)
        return self

    async def explain(self) -> dict[str, Any]:
        """The plan of the pushed-down find() and the stages that follow it."""
        return await self._runner.run(self._sync.explain)

    async def to_list(self, length: int | None = None) -> list[Doc]:
        """The records not read yet. With ``length``, at most that many, and
        the cursor stays open for the rest."""
        return await _to_list(self, length)

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Doc:
        return await self._next_row()

    def _rows(self, n: int) -> tuple[list[Row], bool]:
        rows: list[Row] = []
        size = 0
        for doc in self._sync._resume():
            rows.append((doc, None))
            size += size_of(doc)
            if len(rows) >= n or size >= CHUNK_BYTES:
                self._sync._pause()
                return rows, False
        return rows, True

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
