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
  cursor and rolling back do it inline, and it only updates a registry.
* **Slow callbacks.** asyncio's debug mode reports a callback that held the
  loop for longer than :data:`SLOW_CALLBACK`. Time spent collecting garbage
  is not counted: a collection stops every thread, whatever it was doing.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import gc
import inspect
import logging
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine
from types import TracebackType
from typing import Any, TypeVar

from senorita.client.aio import (
    AsyncAggregationCursor,
    AsyncCluster,
    AsyncCollection,
    AsyncCursor,
    AsyncDatabase,
    AsyncTransaction,
)
from senorita.storage import btree, memory

T = TypeVar("T")

#: A callback that holds the event loop longer than this fails the test.
SLOW_CALLBACK = 0.1

# --- storage engine calls on an event loop's thread -----------------------------------

#: Engine calls made on a thread running an event loop, since the last check.
LOOP_ENGINE_CALLS: list[str] = []

_ENGINE_METHODS = ("snapshot", "commit", "vacuum", "vacuum_step", "checkpoint", "check", "stats")
_SNAPSHOT_METHODS = ("get", "scan", "count", "get_many")


def _guard(cls: type, name: str) -> None:
    real = getattr(cls, name)

    @functools.wraps(real)
    def guarded(*args: Any, **kwargs: Any) -> Any:
        if asyncio._get_running_loop() is not None:
            LOOP_ENGINE_CALLS.append(f"{cls.__module__}.{cls.__qualname__}.{name}")
        return real(*args, **kwargs)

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


class SlowCallbacks(logging.Handler):
    """Collects asyncio's debug-mode reports of callbacks that blocked the
    loop, leaving out the time they spent collecting garbage."""

    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.reports: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if not (message.startswith("Executing ") and " took " in message):
            return
        took = record.args[-1] if isinstance(record.args, tuple) and record.args else None
        if not isinstance(took, float):
            self.reports.append(message)
            return
        now = time.monotonic()  # the callback has just ended
        collecting = _COLLECTIONS.within(now - took, now)
        if took - collecting >= SLOW_CALLBACK:
            self.reports.append(f"{message}, {collecting:.3f} s of it collecting garbage")


def assert_loop_never_blocked(slow: SlowCallbacks) -> None:
    """Fail if the event loop's thread called a storage engine, or a callback
    was slow, since the last check."""
    calls = LOOP_ENGINE_CALLS.copy()
    LOOP_ENGINE_CALLS.clear()
    assert not calls, f"storage engine calls on the event loop's thread: {calls}"
    assert not slow.reports, f"callbacks blocked the event loop: {slow.reports}"


def run_in_debug_loop[R](coro: Coroutine[Any, Any, R]) -> R:
    """Run ``coro`` in a fresh event loop in debug mode, with both checks."""
    slow = SlowCallbacks()
    logger = logging.getLogger("asyncio")
    logger.addHandler(slow)
    LOOP_ENGINE_CALLS.clear()
    try:
        with asyncio.Runner(debug=True) as runner:
            runner.get_loop().slow_callback_duration = SLOW_CALLBACK
            result = runner.run(coro)
    finally:
        logger.removeHandler(slow)
    assert_loop_never_blocked(slow)
    return result


class Bridge:
    """An event loop in a background thread, in debug mode."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.loop.set_debug(True)
        self.loop.slow_callback_duration = SLOW_CALLBACK
        self.slow = SlowCallbacks()
        logging.getLogger("asyncio").addHandler(self.slow)
        LOOP_ENGINE_CALLS.clear()
        self.died: BaseException | None = None
        self._thread = threading.Thread(target=self._serve, name="bridge", daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        try:
            self.loop.run_forever()
        except BaseException as exc:  # e.g. a KeyboardInterrupt, which asyncio lets out
            self.died = exc

    def run(self, awaitable: Awaitable[T]) -> T:
        async def wrapper() -> T:
            return await awaitable

        future = asyncio.run_coroutine_threadsafe(wrapper(), self.loop)
        while not future.done():
            concurrent.futures.wait([future], timeout=1)
            if not future.done() and not self._thread.is_alive():
                # Fail, instead of waiting for an answer that will never come.
                raise AssertionError(f"the event loop died: {self.died!r}")
        return future.result()

    def close(self) -> None:
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join()
        self.loop.close()
        logging.getLogger("asyncio").removeHandler(self.slow)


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
            return await asyncio.to_thread(fn, SyncTransaction(self, txn), *a, **k)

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

    def create_collection(self, name: str, *, exist_ok: bool = False) -> SyncCollection:
        return SyncCollection(
            self, self._bridge.run(self._async.create_collection(name, exist_ok=exist_ok))
        )

    def rename(self, new_name: str) -> SyncDatabase:
        return SyncDatabase(self._cluster, self._bridge.run(self._async.rename(new_name)))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, SyncDatabase) and other._async == self._async

    def __hash__(self) -> int:
        return hash(self._async)


class SyncCollection(_Bridged):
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
_bridge_coroutines(SyncCursor, AsyncCursor, skip=set())
_bridge_coroutines(SyncCursor, AsyncAggregationCursor, skip=set())
