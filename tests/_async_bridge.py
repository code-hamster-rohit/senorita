"""Drive the async API from synchronous tests, so the shared suite runs through it too.

The ``cluster`` fixture's async variants hand tests a :class:`SyncCluster`. It
looks like ``senorita.Cluster``, but every call goes through ``AsyncCluster``
on an event loop running in a background thread, in asyncio debug mode.
Internals that tests reach for (``cluster._engine``, ``coll._meta(...)``) come
from the sync objects underneath, unchanged.

Every coroutine method of the async classes is bridged automatically, so a
method added to the async API is exercised by the shared suite at once.

Two checks fail a test whose event loop was blocked (``async def`` tests get
them too, see conftest):

* **Storage engine calls on the loop's thread.** Every read or write a
  storage engine makes on a thread that is running an event loop is
  recorded, however quick it was. Releasing a snapshot is allowed: closing a
  cursor and rolling back do it inline, and it only updates a registry. So are
  the reads of a snapshot that never waits (``at_once``).
* **Slow callbacks.** Every callback of the loop is timed. One that keeps the
  loop's thread computing for :data:`SLOW_CALLBACK` seconds, or holds the
  loop for :data:`STALL_LIMIT` seconds in all, fails the test (see
  :func:`blocked`). Time spent collecting garbage is not counted: a
  collection stops every thread, whatever it was doing.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import functools
import gc
import inspect
import os
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Iterator
from types import TracebackType
from typing import Any, TypeVar

import pytest

from senorita._client._functions import identity, running
from senorita._client.aio import (
    AsyncAggregationCursor,
    AsyncCluster,
    AsyncCollection,
    AsyncCursor,
    AsyncDatabase,
    AsyncGroups,
    AsyncSelection,
    AsyncTransaction,
)
from senorita.storage import btree, memory

T = TypeVar("T")

#: A callback that keeps the event loop's thread computing this long fails the test.
SLOW_CALLBACK = 0.1
#: A callback that holds the event loop this long, computing or not, fails it too.
STALL_LIMIT = 1.0

# --- storage engine calls on an event loop's thread -----------------------------------

#: Engine calls made on a thread running an event loop, since the last check.
LOOP_ENGINE_CALLS: list[str] = []

_ENGINE_METHODS = ("snapshot", "commit", "vacuum", "vacuum_step", "checkpoint", "check", "stats")
_SNAPSHOT_METHODS = ("get", "scan", "chunk", "select", "documents", "count", "get_many")


def _guard(cls: type, name: str) -> None:
    real = getattr(cls, name)

    @functools.wraps(real)
    def guarded(self: Any, *args: Any, **kwargs: Any) -> Any:
        if asyncio._get_running_loop() is not None:
            at_once = args == (True,) if name == "snapshot" else getattr(self, "at_once", False)
            if not at_once:
                LOOP_ENGINE_CALLS.append(f"{cls.__module__}.{cls.__qualname__}.{name}")
        return real(self, *args, **kwargs)

    setattr(cls, name, guarded)


def _guard_engines() -> None:
    for engine in (btree.BTreeEngine, memory.MemoryEngine):
        for name in (*_ENGINE_METHODS, "close"):
            if hasattr(engine, name):
                _guard(engine, name)
    for snapshot in (btree._Snapshot, memory._Snapshot):
        for name in _SNAPSHOT_METHODS:
            if hasattr(snapshot, name):
                _guard(snapshot, name)


_guard_engines()

# --- slow callbacks --------------------------------------------------------------------


class _Collections:
    """When the garbage collector ran (monotonic times)."""

    def __init__(self) -> None:
        self._spans: deque[tuple[float, float]] = deque(maxlen=10_000)
        self._started = 0.0
        gc.callbacks.append(self._record)

    def _record(self, phase: str, info: dict[str, int]) -> None:
        now = time.monotonic()
        if phase == "start":
            self._started = now
        else:
            self._spans.append((self._started, now))

    def within(self, start: float, end: float) -> float:
        """Seconds spent collecting between ``start`` and ``end``."""
        return sum(max(0.0, min(end, e) - max(start, s)) for s, e in tuple(self._spans))


_COLLECTIONS = _Collections()


def blocked(wall: float, cpu: float, collecting: float) -> bool:
    """Whether a callback that took ``wall`` seconds, ``cpu`` of them
    computing on the loop's thread and ``collecting`` of them collecting
    garbage, blocked its loop.

    Wall time alone would also count time the operating system ran other
    threads instead of the loop's: on a busy machine, steps that only hand
    work to a thread pool took over 100 ms. So a callback fails for
    computing :data:`SLOW_CALLBACK` seconds (work done on the loop), or for
    holding the loop :data:`STALL_LIMIT` seconds whatever it did (waiting:
    a sleep, a lock, I/O). Storage engine calls on the loop fail whatever
    they take (``LOOP_ENGINE_CALLS``).
    """
    return cpu - collecting >= SLOW_CALLBACK or wall - collecting >= STALL_LIMIT


class SlowCallbacks:
    """Times every callback of one event loop; ``reports`` lists those that blocked it."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.reports: list[str] = []
        self._loop = loop
        _WATCHED[loop] = self

    def close(self) -> None:
        _WATCHED.pop(self._loop, None)


_WATCHED: dict[object, SlowCallbacks] = {}  # by event loop
_run_handle = asyncio.Handle._run


def _timed_run(handle: asyncio.Handle) -> None:
    slow = _WATCHED.get(getattr(handle, "_loop", None))
    if slow is None:
        _run_handle(handle)
        return
    started, cpu = time.monotonic(), time.thread_time()
    try:
        _run_handle(handle)
    finally:
        ended = time.monotonic()
        wall = ended - started
        if wall >= SLOW_CALLBACK:
            cpu = time.thread_time() - cpu
            collecting = _COLLECTIONS.within(started, ended)
            if blocked(wall, cpu, collecting):
                owner = getattr(getattr(handle, "_callback", None), "__self__", None)  # a task
                what = repr(owner) if isinstance(owner, asyncio.Task) else repr(handle)
                slow.reports.append(
                    f"{what} took {wall:.3f} s: {cpu:.3f} s computing, "
                    f"{collecting:.3f} s collecting garbage"
                )


setattr(asyncio.Handle, "_run", _timed_run)  # noqa: B010 (a private method)


def started_executor() -> concurrent.futures.ThreadPoolExecutor:
    """A loop's default executor (``asyncio.to_thread``) with every thread
    already running. Call it off the loop: a pool starts threads on demand,
    and the caller waits until each new one runs, which would hold up the
    loop's thread (``senorita.open_async`` starts its own pool the same way)."""
    size = min(32, (os.cpu_count() or 1) + 4)  # asyncio's default
    pool = concurrent.futures.ThreadPoolExecutor(size, thread_name_prefix="loop-default")
    go = threading.Event()
    try:
        for _ in range(size):
            pool.submit(go.wait)
    finally:
        go.set()
    return pool


def assert_loop_never_blocked(slow: SlowCallbacks) -> None:
    """Fail if the event loop's thread called a storage engine, or a callback
    was slow, since the last check."""
    calls = LOOP_ENGINE_CALLS.copy()
    LOOP_ENGINE_CALLS.clear()
    assert not calls, f"storage engine calls on the event loop's thread: {calls}"
    assert not slow.reports, f"callbacks blocked the event loop: {slow.reports}"


async def start_gradually[T](coros: Iterable[Coroutine[Any, Any, T]]) -> list[asyncio.Task[T]]:
    """A task for each of ``coros``, at most 10 per step of the event loop. In
    debug mode, creating a task records where it was created, about 1 ms each: a
    test step starting 200 at once would exceed the slow-callback limit by
    itself, through no fault of the API under test."""
    tasks: list[asyncio.Task[T]] = []
    for coro in coros:
        tasks.append(asyncio.create_task(coro))
        if len(tasks) % 10 == 0:
            await asyncio.sleep(0)
    return tasks


async def gather_gradually[T](coros: Iterable[Coroutine[Any, Any, T]]) -> list[T]:
    """``asyncio.gather(*coros)``, started gradually."""
    return await asyncio.gather(*await start_gradually(coros))


def run_in_debug_loop[R](coro: Coroutine[Any, Any, R]) -> R:
    """Run ``coro`` in a fresh event loop in debug mode, with both checks."""
    LOOP_ENGINE_CALLS.clear()
    with asyncio.Runner(debug=True) as runner:
        loop = runner.get_loop()
        loop.slow_callback_duration = SLOW_CALLBACK  # asyncio's own warnings, for the log
        loop.set_default_executor(started_executor())
        slow = SlowCallbacks(loop)
        try:
            result = runner.run(coro)
        finally:
            slow.close()
    assert_loop_never_blocked(slow)
    return result


class Bridge:
    """An event loop in a background thread, in debug mode. It ends as the one of
    ``asyncio.run()`` does: tasks that are left over, such as one that reads ahead for a
    cursor, are cancelled, and it waits for them."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.loop.set_debug(True)
        self.loop.slow_callback_duration = SLOW_CALLBACK  # asyncio's own warnings, for the log
        self.loop.set_default_executor(started_executor())
        self.slow = SlowCallbacks(self.loop)
        LOOP_ENGINE_CALLS.clear()
        self.died: BaseException | None = None
        #: In a thread: whether it works for a task of the loop (see ``in_thread()``).
        self._here = threading.local()
        self._thread = threading.Thread(target=self._serve, name="bridge", daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        try:
            with asyncio.Runner(loop_factory=lambda: self.loop):  # it closes the loop, too
                self.loop.run_forever()
        except BaseException as exc:  # e.g. a KeyboardInterrupt, which asyncio lets out
            self.died = exc

    def run(self, awaitable: Awaitable[T]) -> T:
        function = running.get()
        if function is not None and not (
            getattr(self._here, "helps", False) or function.owner == identity()
        ):
            # A thread that the function has started. On free-threaded Python, it got
            # the variable from there, but it takes no part (see ``Running.owner``).
            function = None

        async def wrapper() -> T:
            if function is None:
                running.set(None)
                return await awaitable
            # A decorated function runs, in a thread (see ``asynchronous()``), and
            # waits for this. So this is a part of it, although not in its task.
            owner, function.owner = function.owner, identity()
            try:
                return await awaitable
            finally:
                function.owner = owner

        future = asyncio.run_coroutine_threadsafe(wrapper(), self.loop)
        while not future.done():
            concurrent.futures.wait([future], timeout=1)
            if not future.done() and not self._thread.is_alive():
                # Fail, instead of waiting for an answer that will never come.
                raise AssertionError(f"the event loop died: {self.died!r}")
        return future.result()

    async def in_thread(self, function: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        """``function()`` in a thread, which works for the task that waits for it here."""

        def work() -> T:
            self._here.helps = True
            try:
                return function(*args, **kwargs)
            finally:
                self._here.helps = False

        return await asyncio.to_thread(work)

    def asynchronous(self, function: Callable[..., T]) -> Callable[..., Awaitable[T]]:
        """An async function that does what ``function`` does. This one drives the
        async API through the bridge, so it needs a thread while the loop goes on."""

        @functools.wraps(function)
        async def call(*args: Any, **kwargs: Any) -> T:
            return await self.in_thread(function, *args, **kwargs)

        return call

    def synchronous(self, function: Callable[..., Awaitable[T]]) -> Callable[..., T]:
        """A function that waits for an async one."""

        @functools.wraps(function)
        def call(*args: Any, **kwargs: Any) -> T:
            return self.run(function(*args, **kwargs))

        return call

    def close(self) -> None:
        with contextlib.suppress(RuntimeError):  # it died before, and is closed
            self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join()
        self.slow.close()
        if self.died is not None:
            raise AssertionError(f"the event loop died: {self.died!r}")


class _Bridged:
    """Forwards what it does not wrap (the internals tests use) to the sync
    object underneath."""

    _bridge: Bridge
    _async: Any
    _target: Any

    def __getattr__(self, name: str) -> Any:
        if name in ("_bridge", "_async", "_target"):
            raise AttributeError(name)
        return getattr(self._target, name)

    def __repr__(self) -> str:  # dunders bypass __getattr__
        return repr(self._async)


def _bridge_coroutines(sync_cls: type[_Bridged], async_cls: type, *, skip: set[str]) -> None:
    """Give ``sync_cls`` a blocking method for every public coroutine method of ``async_cls``."""

    def bridged(name: str) -> Callable[..., Any]:
        def call(self: _Bridged, *args: Any, **kwargs: Any) -> Any:
            return self._bridge.run(getattr(self._async, name)(*args, **kwargs))

        call.__name__ = name
        return call

    for name in dir(async_cls):  # inherited methods too, such as the cursors' close()
        if name.startswith("_") or name in skip or name in vars(sync_cls):
            continue
        if inspect.iscoroutinefunction(getattr(async_cls, name)):
            setattr(sync_cls, name, bridged(name))


class SyncCluster(_Bridged):
    def __init__(self, bridge: Bridge, cluster: AsyncCluster) -> None:
        self._bridge = bridge
        self._async = cluster
        self._target = cluster.sync

    def database(self, name: str) -> SyncDatabase:
        return SyncDatabase(self, self._async.database(name))

    def __getitem__(self, name: str) -> SyncDatabase:
        return self.database(name)

    def create_database(self, name: str, *, exist_ok: bool = False) -> SyncDatabase:
        created = self._bridge.run(self._async.create_database(name, exist_ok=exist_ok))
        return SyncDatabase(self, created)

    def transaction(self) -> SyncTransaction:
        return SyncTransaction(self)

    def run_transaction(
        self, fn: Callable[..., T], /, *args: Any, max_retries: int = 5, **kwargs: Any
    ) -> T:
        async def attempt(txn: AsyncTransaction, *a: Any, **k: Any) -> T:
            # The test's function is synchronous and drives the transaction
            # through this bridge, so it runs in a thread of its own while the
            # loop stays free.
            return await self._bridge.in_thread(fn, SyncTransaction(self, txn), *a, **k)

        result: T = self._bridge.run(
            self._async.run_transaction(attempt, *args, max_retries=max_retries, **kwargs)
        )
        return result

    def __enter__(self) -> SyncCluster:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class SyncTransaction(_Bridged):
    def __init__(self, cluster: SyncCluster, txn: AsyncTransaction | None = None) -> None:
        self._cluster = cluster
        self._bridge = cluster._bridge
        if txn is None:  # like cluster.transaction() in the sync API: started at once
            txn = self._bridge.run(cluster._async.transaction())
        self._async = txn
        self._target = txn._sync

    @property
    def cluster(self) -> SyncCluster:
        return self._cluster

    @property
    def active(self) -> bool:
        return bool(self._async.active)

    def database(self, name: str) -> SyncDatabase:
        return SyncDatabase(self._cluster, self._async.database(name))

    def __getitem__(self, name: str) -> SyncDatabase:
        return self.database(name)

    def __enter__(self) -> SyncTransaction:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._bridge.run(self._async.__aexit__(exc_type, exc, tb))


class SyncDatabase(_Bridged):
    def __init__(self, cluster: SyncCluster, database: AsyncDatabase) -> None:
        self._cluster = cluster
        self._bridge = cluster._bridge
        self._async = database
        self._target = database._sync

    @property
    def cluster(self) -> SyncCluster:
        return self._cluster

    def collection(self, name: str) -> SyncCollection:
        return SyncCollection(self, self._async.collection(name))

    def __getitem__(self, name: str) -> SyncCollection:
        return self.collection(name)

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_") or hasattr(type(self._target), name):
            return super().__getattr__(name)
        return SyncCollection(self, getattr(self._async, name))

    def create_collection(self, name: str, **options: Any) -> SyncCollection:
        made = self._bridge.run(self._async.create_collection(name, **options))
        return SyncCollection(self, made)

    def rename(self, new_name: str) -> SyncDatabase:
        return SyncDatabase(self._cluster, self._bridge.run(self._async.rename(new_name)))

    def transaction(self, function: Any = ..., /) -> Any:
        if not inspect.isfunction(function) or not _plain(function):
            return self._async.transaction(function)  # a mistake
        work = self._bridge.asynchronous(function)
        return self._bridge.synchronous(self._async.transaction(work))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, SyncDatabase) and other._async == self._async

    def __hash__(self) -> int:
        return hash(self._async)


class _SyncRecords(_Bridged):
    """The short words of collections and selections."""

    def where(self, /, *conditions: Any, **values: Any) -> SyncSelection:
        return SyncSelection(self._bridge, self._async.where(*conditions, **values))

    def all(self) -> SyncSelection:
        return SyncSelection(self._bridge, self._async.all())

    def sort(self, *fields: Any) -> SyncSelection:
        return SyncSelection(self._bridge, self._async.sort(*fields))

    def limit(self, count: int) -> SyncSelection:
        return SyncSelection(self._bridge, self._async.limit(count))

    def skip(self, count: int) -> SyncSelection:
        return SyncSelection(self._bridge, self._async.skip(count))

    def only(self, *fields: Any) -> SyncSelection:
        return SyncSelection(self._bridge, self._async.only(*fields))

    def group(self, *fields: Any) -> SyncGroups:
        return SyncGroups(self._bridge, self._async.group(*fields))

    def __iter__(self) -> Iterator[Any]:
        records = aiter(self._async)
        while True:
            try:
                yield self._bridge.run(anext(records))
            except StopAsyncIteration:
                return

    def __bool__(self) -> bool:
        with pytest.raises(TypeError, match="await"):
            bool(self._async)
        return self._bridge.run(self._async.first()) is not None

    def __contains__(self, key: object) -> bool:
        return key in self._target


class SyncSelection(_SyncRecords):
    def __init__(self, bridge: Bridge, selection: AsyncSelection) -> None:
        self._bridge = bridge
        self._async = selection
        self._target = selection._sync


class SyncGroups(_Bridged):
    def __init__(self, bridge: Bridge, groups: AsyncGroups) -> None:
        self._bridge = bridge
        self._async = groups
        self._target = groups._sync


def _plain(function: Callable[..., Any]) -> bool:
    return not (
        inspect.iscoroutinefunction(function)
        or inspect.isgeneratorfunction(function)
        or inspect.isasyncgenfunction(function)
    )


def _unbridged(value: Any) -> Any:
    return value._async if isinstance(value, _SyncRecords) else value


class SyncCollection(_SyncRecords):
    def __init__(self, database: SyncDatabase, collection: AsyncCollection) -> None:
        self._database = database
        self._bridge = database._bridge
        self._async = collection
        self._target = collection._sync

    @property
    def database(self) -> SyncDatabase:
        return self._database

    def find(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return SyncCursor(self._bridge, self._async.find(*args, **kwargs))

    def aggregate(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return SyncCursor(self._bridge, self._async.aggregate(*args, **kwargs))

    def update(self, *args: Any, **kwargs: Any) -> Any:
        if len(args) != 1 or not inspect.isfunction(args[0]) or not _plain(args[0]):
            return self._async.update(*args, **kwargs)
        work = self._bridge.asynchronous(args[0])
        call = self._bridge.synchronous(self._async.update(work))

        @functools.wraps(call)
        def update(*args: Any, **kwargs: Any) -> Any:
            return call(*map(_unbridged, args), **kwargs)

        return update

    def rule(self, function: Any = ..., /) -> Any:
        return self._async.rule(function)

    def delete(self, *args: Any, **kwargs: Any) -> Any:
        return self._async.delete(*args, **kwargs)

    def rename(self, new_name: str) -> SyncCollection:
        return SyncCollection(self._database, self._bridge.run(self._async.rename(new_name)))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, SyncCollection) and other._async == self._async

    def __hash__(self) -> int:
        return hash(self._async)


class SyncCursor(_Bridged):
    """A sync face for :class:`AsyncCursor` and :class:`AsyncAggregationCursor`."""

    def __init__(self, bridge: Bridge, cursor: AsyncCursor | AsyncAggregationCursor) -> None:
        self._bridge = bridge
        self._async = cursor
        self._target = cursor._sync

    def _modify(self, name: str, *args: Any, **kwargs: Any) -> SyncCursor:
        getattr(self._async, name)(*args, **kwargs)
        return self

    def sort(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return self._modify("sort", *args, **kwargs)

    def skip(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return self._modify("skip", *args, **kwargs)

    def limit(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return self._modify("limit", *args, **kwargs)

    def hint(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return self._modify("hint", *args, **kwargs)

    def after(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return self._modify("after", *args, **kwargs)

    def batch_size(self, *args: Any, **kwargs: Any) -> SyncCursor:
        return self._modify("batch_size", *args, **kwargs)

    @property
    def last_token(self) -> str | None:
        token: str | None = self._async.last_token
        return token

    def __iter__(self) -> SyncCursor:
        return self

    def __next__(self) -> dict[str, Any]:
        try:
            doc: dict[str, Any] = self._bridge.run(self._async.__anext__())
        except StopAsyncIteration:
            raise StopIteration from None
        return doc

    def __enter__(self) -> SyncCursor:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


_bridge_coroutines(SyncCluster, AsyncCluster, skip={"run_transaction"})
_bridge_coroutines(SyncTransaction, AsyncTransaction, skip=set())
_bridge_coroutines(SyncDatabase, AsyncDatabase, skip=set())
_bridge_coroutines(SyncCollection, AsyncCollection, skip=set())
_bridge_coroutines(SyncSelection, AsyncSelection, skip=set())
_bridge_coroutines(SyncGroups, AsyncGroups, skip=set())
_bridge_coroutines(SyncCursor, AsyncCursor, skip=set())
_bridge_coroutines(SyncCursor, AsyncAggregationCursor, skip=set())
