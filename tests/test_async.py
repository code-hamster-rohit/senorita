"""The asyncio API: what the shared suite (the async variants of the
``cluster`` fixture) cannot show. ``async def`` tests run in debug mode, and a
storage engine call on the event loop's thread, or a callback that blocks the
loop, fails them (see conftest)."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import gc
import inspect
import itertools
import subprocess
import sys
import threading
import time
from collections.abc import AsyncIterator, Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import (
    F,
    InvalidOperation,
    Migration,
    ResourceLimitExceeded,
    ValidationError,
    trusted,
)
from senorita._client import _plans, _runner
from senorita._client import aio as aio_module
from senorita._client import main as main_module
from senorita._client._runner import Lane, Runner, _Call, _Inbox, settle
from senorita._client.aggregation import AggregationCursor
from senorita._client.aio import (
    AsyncAggregationCursor,
    AsyncCluster,
    AsyncClusterEncryption,
    AsyncCollection,
    AsyncCursor,
    AsyncDatabase,
    AsyncGroups,
    AsyncTransaction,
    _Opening,
)
from senorita._client.cursor import Cursor
from senorita._client.encryption import ClusterEncryption
from senorita._client.selection import Groups
from senorita.errors import CorruptionError
from senorita.storage import NotAtOnce, WriteBatch, btree, memory

from ._async_bridge import Bridge, blocked, gather_gradually, run_in_debug_loop
from .conftest import DISK_CONFIG, ENCRYPTED_CONFIG

Opener = Callable[..., _Opening]


@pytest.fixture(params=["memory", "btree", "encrypted"])
def open_cluster(request: pytest.FixtureRequest, tmp_path: Path) -> Opener:
    """``open_cluster(**overrides)`` opens an async cluster on either engine,
    and on encrypted files."""

    def opener(**overrides: Any) -> _Opening:
        if request.param == "memory":
            return senorita.open_async(**overrides)
        config = ENCRYPTED_CONFIG if request.param == "encrypted" else DISK_CONFIG
        config = config.with_overrides(**overrides)
        return senorita.open_async(tmp_path / "c", create=True, config=config)

    return opener


@pytest.fixture
def in_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    """For what happens on the way to a thread and back: each read goes there, also one
    that the event loop's own thread could make at once."""

    async def refuse(self: Runner, read: Any, /, *args: Any) -> Any:
        raise NotAtOnce

    monkeypatch.setattr(Runner, "at_once", refuse)


# --- the API surface ----------------------------------------------------------------

PAIRS = [
    (senorita.Cluster, AsyncCluster),
    (senorita.Database, AsyncDatabase),
    (senorita.Collection, AsyncCollection),
    (Cursor, AsyncCursor),
    (AggregationCursor, AsyncAggregationCursor),
    (senorita.Transaction, AsyncTransaction),
    (ClusterEncryption, AsyncClusterEncryption),
    (senorita.Selection, senorita.AsyncSelection),
    (Groups, AsyncGroups),
]
#: Async names of sync protocol methods.
DUNDERS = {
    "__enter__": "__aenter__",
    "__exit__": "__aexit__",
    "__iter__": "__aiter__",
    "__next__": "__anext__",
}
#: Methods that stay synchronous: handles and cursor modifiers touch no storage.
SYNCHRONOUS = {"database", "collection", "__getitem__", "find", "aggregate", "transaction"}
SYNCHRONOUS |= {"sort", "skip", "limit", "hint", "after", "batch_size", "__iter__"}
SYNCHRONOUS |= {"where", "all", "only", "group"}
#: So do the lines above a function (the third one is ``Collection.update()``).
SYNCHRONOUS |= {"rule"}
#: A collection refuses these two at once, unless ``update`` stands above a function:
#: there is nothing to wait for.
REFUSED = {"update", "delete"}


def public_members(cls: type) -> dict[str, Any]:
    members = {}
    for name, member in inspect.getmembers(cls):
        if not name.startswith("_") or name in DUNDERS or name == "__getitem__":
            members[name] = member
    return members


def parameters(fn: Callable[..., Any]) -> list[tuple[str, Any, Any]]:
    return [(p.name, p.kind, p.default) for p in inspect.signature(fn).parameters.values()]


@pytest.mark.parametrize(("sync_cls", "async_cls"), PAIRS)
def test_every_sync_method_has_an_async_twin(sync_cls: type, async_cls: type) -> None:
    for name, member in public_members(sync_cls).items():
        twin_name = DUNDERS.get(name, name)
        assert hasattr(async_cls, twin_name), f"{async_cls.__name__} lacks {twin_name}"
        twin = getattr(async_cls, twin_name)
        if isinstance(member, property):
            assert isinstance(twin, property), f"{async_cls.__name__}.{name}"
            continue
        if name in DUNDERS:
            continue
        assert parameters(twin) == parameters(member), f"{async_cls.__name__}.{name}"
        at_once = name in SYNCHRONOUS or (sync_cls is senorita.Collection and name in REFUSED)
        assert inspect.iscoroutinefunction(twin) is not at_once, f"{async_cls.__name__}.{name}"


def test_the_checks_catch_a_blocked_loop() -> None:
    """The checks every async test runs under (see ``tests/_async_bridge.py``)."""

    async def inline_read() -> None:
        async with senorita.open_async() as cluster:
            await cluster["db"]["c"].insert_one({"_id": 1})
            cluster.sync["db"]["c"].find_one({"_id": 1})  # on the loop's thread

    with pytest.raises(AssertionError, match="storage engine calls"):
        run_in_debug_loop(inline_read())

    async def compute() -> None:
        deadline = time.thread_time() + 0.2
        while time.thread_time() < deadline:
            pass

    with pytest.raises(AssertionError, match="blocked the event loop"):
        run_in_debug_loop(compute())

    async def wait() -> None:
        time.sleep(1.1)

    with pytest.raises(AssertionError, match="blocked the event loop"):
        run_in_debug_loop(wait())


def test_what_counts_as_blocking() -> None:
    assert blocked(wall=0.15, cpu=0.15, collecting=0.0)  # computing on the loop
    assert blocked(wall=1.2, cpu=0.0, collecting=0.0)  # waiting: a sleep, a lock, I/O
    assert not blocked(wall=0.15, cpu=0.01, collecting=0.0)  # other threads ran meanwhile
    assert not blocked(wall=0.16, cpu=0.16, collecting=0.15)  # collecting garbage
    assert not blocked(wall=1.2, cpu=0.2, collecting=1.1)


def test_the_package_exports_the_async_api() -> None:
    assert senorita.open_async is senorita._client.open_async
    for cls in (AsyncCluster, AsyncDatabase, AsyncCollection, AsyncCursor, AsyncTransaction):
        assert getattr(senorita, cls.__name__) is cls


async def test_reprs_mirror_the_sync_ones(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["shop"]["orders"]
        assert repr(cluster) == "<Async" + repr(cluster.sync)[1:]
        assert repr(coll) == "<AsyncCollection 'shop.orders'>"
        assert repr(coll.find()) == "<AsyncCursor on shop.orders>"
        txn = cluster.transaction()
        assert repr(txn) == "<AsyncTransaction not started>"
        async with txn:
            assert repr(txn["shop"]) == "<AsyncDatabase 'shop' in a transaction>"
            assert repr(txn).startswith("<AsyncTransaction active at ts ")
        assert repr(txn).startswith("<AsyncTransaction committed at ts ")
    assert repr(cluster).endswith(" closed>")


# --- opening and closing --------------------------------------------------------------


async def test_open_by_await_or_by_context_manager(open_cluster: Opener) -> None:
    cluster = await open_cluster()
    await cluster["db"]["c"].insert_one({"_id": 1})
    assert await cluster.list_databases() == ["db"]
    await cluster.close()
    await cluster.close()  # idempotent
    assert cluster.closed
    with pytest.raises(InvalidOperation, match="closed"):
        await cluster["db"]["c"].find_one()
    async with open_cluster() as again:
        assert isinstance(again, AsyncCluster)
    assert again.closed


@pytest.mark.parametrize("what", ["cluster", "database"])
async def test_opening_is_cancelled(
    what: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What was opened for the caller is closed again, and does not lock its folder."""
    module = aio_module if what == "cluster" else main_module
    real = module.open_cluster
    opened: list[senorita.Cluster] = []

    def slow(*args: Any, **kwargs: Any) -> senorita.Cluster:
        opened.append(real(*args, **kwargs))
        time.sleep(0.2)
        return opened[-1]

    def opening() -> Any:
        if what == "cluster":
            return senorita.open_async(tmp_path / "c", create=True, config=DISK_CONFIG)
        return senorita.asyncio.open(tmp_path / "c", config=DISK_CONFIG)

    monkeypatch.setattr(module, "open_cluster", slow)
    threads = threading.active_count()
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await opening()
    assert opened[0].closed
    monkeypatch.undo()
    again = await opening()
    assert again.cluster is not opened[0] if what == "database" else again.sync is not opened[0]
    await again.close()
    for _ in range(500):  # they end by themselves
        if threading.active_count() <= threads:
            break
        await asyncio.sleep(0.01)
    assert threading.active_count() <= threads


async def test_a_call_at_the_moment_of_the_shutdown() -> None:
    """It is made or refused. If it came after the last thread, it would wait for ever."""
    runner = Runner()
    work = runner._work

    class Slow:
        """The last moment between the look whether it is closed, and the call."""

        get = work.get

        def put(self, call: Any) -> None:
            if call is not None:
                other = threading.Thread(target=end)
                other.start()
                other.join(0.2)
            work.put(call)

    def end() -> None:
        runner.shutdown()
        runner.join()

    runner._work = Slow()  # type: ignore[assignment]
    assert await runner.run(lambda: 5) == 5
    with pytest.raises(InvalidOperation, match="closed"):
        await runner.run(lambda: 6)


def test_finished_calls_share_a_wakeup() -> None:
    loop = asyncio.new_event_loop()
    woken: list[Callable[[], None]] = []
    loop.call_soon_threadsafe = woken.append  # type: ignore[assignment, method-assign]
    inbox = _Inbox(loop)
    calls = [_Call(int, inbox) for _ in range(3)]
    for call in calls:
        inbox.put(call)
    (take,) = woken
    take()
    assert all(call.finished and call.future.done() for call in calls)
    inbox.put(_Call(int, inbox))
    assert len(woken) == 2  # the next one wakes it again
    del loop.call_soon_threadsafe
    loop.close()
    late = _Inbox(loop)
    late.put(_Call(int, late))  # nobody waits for it any more, and its thread goes on


def test_loops_that_are_over_are_forgotten() -> None:
    runner = Runner()
    for _ in range(3):
        assert asyncio.run(runner.run(int)) == 0
    assert len(runner._inboxes) == 1
    runner.shutdown()
    runner.join()


def test_work_that_fails_as_its_caller_is_cancelled() -> None:
    """Both in one round of the loop: nobody hears of the error, and the log says
    nothing either."""
    logged = []

    async def main() -> None:
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _, context: logged.append(context["message"]))
        for before in (True, False):
            work = loop.create_future()
            caller = asyncio.ensure_future(settle(work))
            await asyncio.sleep(0)
            if before:
                work.set_exception(KeyError("no"))
            caller.cancel()
            if not before:
                work.set_exception(KeyError("no"))
            with pytest.raises(asyncio.CancelledError):
                await caller
            del work, caller
            gc.collect()

    asyncio.run(main())
    assert logged == []


def test_the_end_of_a_program_that_closes_nothing() -> None:
    """What its threads were given is done, as with the threads of ``asyncio``."""
    program = """if True:
        import asyncio, time
        from senorita._client._runner import Runner

        def slow():
            time.sleep(0.5)
            print("done", flush=True)

        async def main():
            tasks.append(asyncio.ensure_future(Runner().run(slow)))
            await asyncio.sleep(0.05)

        tasks = []
        asyncio.new_event_loop().run_until_complete(main())
        print("over", flush=True)
        """
    ran = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True)
    assert ran.stdout.split() == ["over", "done"], ran.stderr


async def test_who_may_use_the_thread_of_a_function_that_runs_alone() -> None:
    own, runner = Runner(), Runner()
    lane = Lane(own, instead_of=runner)
    assert lane.for_calls_of(runner)
    assert not lane.for_calls_of(own)  # or of another cluster

    async def another_task() -> bool:
        return lane.for_calls_of(runner)

    assert not await asyncio.create_task(another_task())
    own.shutdown()
    runner.shutdown()


async def test_an_error_after_the_reader_has_left(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The next records are read ahead. If that fails and nobody wants them, it is no
    news for the log."""
    logged: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda loop, context: logged.append(context))
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(500)])
        real = AsyncCursor._rows
        failed = threading.Event()

        def fails(self: AsyncCursor, n: int, rows: list[Any]) -> bool:
            done = real(self, n, rows)
            if n > 64:
                failed.set()
                raise senorita.StorageError("the disk is gone")
            return done

        monkeypatch.setattr(AsyncCursor, "_rows", fails)
        async for _ in coll.find():
            break
        while not failed.is_set():
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        gc.collect()
        assert logged == []
        # One who reads on gets it, after the records before it, and once.
        cursor, read = coll.find(sort="_id"), []

        async def read_all() -> None:
            async for record in cursor:
                read.append(record["_id"])

        with pytest.raises(senorita.StorageError):
            await read_all()
        assert read == list(range(64 + 128))
        await read_all()
        assert len(read) == 64 + 128


@pytest.mark.parametrize("closed", [True, False])
@pytest.mark.parametrize("bridged", [False, True])
def test_a_program_that_ends_while_records_are_read_ahead(
    bridged: bool, closed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The end of the event loop waits for the thread that reads. So nothing is left
    over, which asyncio would log (see ``no_error_is_lost``)."""
    real = AsyncCursor._fetch
    ahead: list[asyncio.Task[None] | None] = []
    clusters: list[AsyncCluster] = []

    def slowly(self: AsyncCursor, n: int) -> None:
        real(self, n)
        time.sleep(0.1)

    async def main() -> None:
        cluster = await senorita.open_async(config=DISK_CONFIG)
        clusters.append(cluster)
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(500)])
        monkeypatch.setattr(AsyncCursor, "_fetch", slowly)
        cursor = coll.find()
        await anext(cursor)
        ahead.append(cursor._ahead)
        if closed:
            await cluster.close()

    if bridged:  # the event loop behind the shared suite
        bridge = Bridge()
        try:
            bridge.run(main())
        finally:
            bridge.close()
    else:
        run_in_debug_loop(main())
    clusters.pop().sync.close()
    task = ahead.pop()
    assert task is not None and task.cancelled()
    del task
    gc.collect()


async def test_a_failure_to_close_ends_the_threads(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with open_cluster() as cluster:
        await cluster["db"]["c"].insert_one({"_id": 1})
        reader = cluster.sync["db"]["c"].find()
        assert await asyncio.to_thread(next, reader) == {"_id": 1}
        threads = list(cluster._runner._threads)
        engine = cluster.sync._engine
        real = engine.close

        def fails() -> None:
            real()
            raise senorita.StorageError("the disk is gone")

        monkeypatch.setattr(engine, "close", fails)
        with pytest.raises(senorita.StorageError):
            await cluster.close()
        for thread in threads:
            await asyncio.to_thread(thread.join, 10)
        assert not any(thread.is_alive() for thread in threads)
        with pytest.raises(InvalidOperation, match="closed"):
            await asyncio.to_thread(next, reader)


async def test_every_thread_starts_at_open(open_cluster: Opener) -> None:
    """Operations never start a thread: the event loop would wait for it."""
    async with open_cluster() as cluster:
        runner = cluster._runner
        threads = runner._threads
        assert len(threads) == runner._size
        assert all(thread.is_alive() for thread in threads)
        before = set(threads)
        await gather_gradually(cluster["db"]["c"].insert_one({"_id": i}) for i in range(100))
        assert set(threads) == before


async def test_a_call_that_raises_stop_iteration(open_cluster: Opener) -> None:
    """A future refuses StopIteration: it becomes a RuntimeError, as in a
    generator, whose message does not show the value it carried."""

    def stop() -> None:
        raise StopIteration("a value")

    async with open_cluster() as cluster:
        with pytest.raises(RuntimeError, match=r"^the call raised StopIteration$") as raised:
            await cluster._runner.run(stop)
        assert isinstance(raised.value.__cause__, StopIteration)
        assert await cluster["db"]["c"].find_one() is None  # the runner goes on


async def test_a_fastapi_style_lifespan(open_cluster: Opener) -> None:
    app: dict[str, Any] = {}

    @contextlib.asynccontextmanager
    async def lifespan() -> AsyncIterator[None]:
        async with open_cluster() as cluster:
            app["orders"] = cluster["shop"]["orders"]
            yield

    async def handle(i: int) -> int:  # what a request handler would do
        orders: AsyncCollection = app["orders"]
        await orders.insert_one({"_id": i, "status": "new"})
        return await orders.count({"status": "new"})

    async with lifespan():
        counts = await gather_gradually(handle(i) for i in range(50))
        assert max(counts) == 50
        assert await app["orders"].count() == 50


async def test_concurrent_increments_lose_nothing(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_one({"_id": 1, "n": 0})
        await gather_gradually(coll.update_one({"_id": 1}, {"$inc": {"n": 1}}) for _ in range(200))
        assert await coll.find_one({"_id": 1}) == {"_id": 1, "n": 200}


# --- cancellation -----------------------------------------------------------------------


class Gate:
    """Holds work in a pool thread until released, so a test can cancel its caller then."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()

    def hold(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        def held(*args: Any, **kwargs: Any) -> Any:
            self.entered.set()
            assert self.release.wait(10), "never released"
            return fn(*args, **kwargs)

        return held

    async def wait_entered(self) -> None:
        assert await asyncio.to_thread(self.entered.wait, 10), "never entered"


async def cancel_while_held(task: asyncio.Task[Any], gate: Gate) -> None:
    """Cancel ``task`` while its work is held in a thread: the cancellation
    must wait for the work, then arrive."""
    await gate.wait_entered()
    task.cancel()
    await asyncio.sleep(0.05)
    assert not task.done(), "the cancellation did not wait for the work"
    gate.release.set()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_a_cancelled_write_finishes_before_the_cancellation_arrives(
    open_cluster: Opener,
) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        gate = Gate()
        coll._sync.insert_one = gate.hold(coll._sync.insert_one)  # type: ignore[method-assign]
        task = asyncio.ensure_future(coll.insert_one({"_id": 1}))
        await cancel_while_held(task, gate)
        del coll._sync.insert_one
        # The write happened: the caller learns of the cancellation only after it.
        assert await coll.find_one({"_id": 1}) == {"_id": 1}


async def test_cancelled_again_and_again(open_cluster: Opener) -> None:
    """The caller never leaves before the work is done."""
    logged: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda loop, context: logged.append(context))
    async with open_cluster() as cluster:
        db = cluster["db"]
        steps: list[Migration] = []
        for what in ("insert", "migrate", "migrate and fail"):
            gate = Gate()

            def add(gate: Gate = gate, what: str = what) -> None:
                gate.hold(cluster.sync["db"]["c"].insert_one)({"_id": what})
                if what == "migrate and fail":
                    raise RuntimeError("the change itself fails")

            if what == "insert":
                task = asyncio.ensure_future(db._run(add))
            else:
                steps.append(Migration(len(what), what, lambda db, add=add: add()))
                task = asyncio.ensure_future(db.migrate(steps))
            await gate.wait_entered()
            for _ in range(3):
                task.cancel()
                await asyncio.sleep(0.02)
                assert not task.done(), what
            gate.release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert await db["c"].count({"_id": what}) == 1
        gc.collect()
        assert logged == []


async def test_cancelled_as_the_call_ends(open_cluster: Opener) -> None:
    """The thread has woken the event loop, and before that has its turn, the caller is
    cancelled once more."""
    logged: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda loop, context: logged.append(context))
    async with open_cluster() as cluster:
        gate = Gate()
        task = asyncio.ensure_future(cluster._run(gate.hold(int)))
        await gate.wait_entered()
        task.cancel()
        await asyncio.sleep(0.02)
        inbox = cluster._runner.inbox(asyncio.get_running_loop())
        gate.release.set()
        while not inbox.calls:
            time.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await cluster._run(int) == 0
        assert logged == []


async def test_a_transaction_cancelled_before_commit_rolls_back(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        inside = asyncio.Event()

        async def work() -> None:
            async with cluster.transaction() as txn:
                await txn["db"]["c"].insert_one({"_id": 1})
                inside.set()
                await asyncio.Event().wait()  # until cancelled

        task = asyncio.ensure_future(work())
        await inside.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await cluster["db"]["c"].count() == 0
        assert (await cluster.stats())["open_snapshots"] == 0


async def test_a_started_commit_completes_despite_cancellation(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        gate = Gate()

        async def work() -> None:
            async with cluster.transaction() as txn:
                await txn["db"]["c"].insert_one({"_id": 1})
                txn._sync.commit = gate.hold(txn._sync.commit)  # type: ignore[union-attr, method-assign]

        task = asyncio.ensure_future(work())
        await cancel_while_held(task, gate)
        assert await cluster["db"]["c"].count() == 1  # committed


@pytest.mark.usefixtures("in_threads")
async def test_a_cancelled_cursor_loses_no_records(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": i} for i in range(300)])
        cursor = coll.find(sort="_id")
        gate = Gate()
        cursor._rows = gate.hold(cursor._rows)  # type: ignore[method-assign]
        task = asyncio.ensure_future(cursor.__anext__())
        await cancel_while_held(task, gate)
        del cursor._rows
        # The batch fetched for the cancelled call is returned next.
        assert [d["_id"] async for d in cursor] == list(range(300))


@pytest.mark.usefixtures("in_threads")
async def test_a_list_takes_few_trips_to_a_thread(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": i} for i in range(1000)])
        trips: list[int] = []
        real = AsyncCursor._collect

        def collect(self: AsyncCursor, most: int | None) -> Any:
            docs = real(self, most)
            trips.append(len(docs))
            return docs

        monkeypatch.setattr(AsyncCursor, "_collect", collect)
        numbers = list(range(1000))
        lists = coll.find(sort="_id")
        assert [d["_id"] for d in await lists.to_list()] == numbers
        assert lists.last_token == (await _token(coll, 999))
        trips.clear()
        assert [d["_id"] for d in await coll.find(sort="_id").to_list()] == numbers
        assert trips == [1000]
        trips.clear()
        pages = coll.find(sort="_id")
        assert [d["_id"] for d in await pages.to_list(300)] == numbers[:300]
        assert (await coll.find(sort="_id").after(pages.last_token).to_list(1)) == [{"_id": 300}]  # type: ignore[arg-type]
        assert [d["_id"] for d in await pages.to_list(5)] == numbers[300:305]
        assert (await anext(pages)) == {"_id": 305}  # a loop goes on where the list ended
        assert [d["_id"] for d in await pages.to_list(5)] == numbers[306:311]  # and this after it
        assert pages.last_token == (await _token(coll, 310))
        assert [d["_id"] for d in await pages.to_list()] == numbers[311:]
        assert await pages.to_list() == await pages.to_list(3) == []
        # When the time of a thread is over, others have their turn.
        monkeypatch.setattr(aio_module, "_TRIP", 0.0)
        trips.clear()
        assert [d["_id"] for d in await coll.find(sort="_id").to_list()] == numbers
        assert len(trips) > 3  # one for each list: 64 records, 256, and so on
        assert sum(trips) == 1000
        trips.clear()
        assert len(await coll.aggregate([{"$match": {}}]).to_list()) == 1000


async def _token(coll: AsyncCollection, last: int) -> str | None:
    cursor = coll.find({"_id": last}, sort="_id")
    await anext(cursor)
    return cursor.last_token


@pytest.mark.usefixtures("in_threads")
async def test_the_size_of_batches(open_cluster: Opener, monkeypatch: pytest.MonkeyPatch) -> None:
    sizes: list[int] = []
    for kind in (AsyncCursor, AsyncAggregationCursor):

        def noted(self: Any, n: int, rows: list[Any], real: Any = kind._rows) -> Any:
            sizes.append(n)
            return real(self, n, rows)

        monkeypatch.setattr(kind, "_rows", noted)
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(5000)])
        for find in (coll.find, lambda: coll.aggregate([{"$match": {}}])):
            sizes.clear()
            assert sum([1 async for _ in find()]) == 5000
            assert sizes == [64, 128, 256, 512, *[1024] * 4]
            sizes.clear()
            assert sum([1 async for _ in find().batch_size(2000)]) == 5000
            assert sizes == [2000] * 3
            async with find() as cursor:
                assert (await anext(cursor))["_id"] == 0
                with pytest.raises(InvalidOperation, match="after iteration has started"):
                    cursor.batch_size(5)
                sync = cursor._sync
                assert getattr(sync, "_find", sync)._batch != 5
            fixed = find().batch_size(7)._sync
            assert getattr(fixed, "_find", fixed)._batch == 7


@pytest.mark.usefixtures("in_threads")
async def test_a_list_of_what_a_loop_left(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    trips: list[str] = []
    for method in (AsyncCursor._fetch, AsyncCursor._collect):

        def noted(self: Any, *args: Any, real: Any = method) -> Any:
            trips.append(real.__name__)
            return real(self, *args)

        monkeypatch.setattr(AsyncCursor, method.__name__, noted)
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(3000)])

        def ids(records: list[dict[str, Any]]) -> list[int]:
            return [record["_id"] for record in records]

        # The next batch is on its way: the list waits for it, and gets the rest at once.
        for length in (None, 500):
            trips.clear()
            cursor = coll.find(sort="_id")
            real, gate = cursor._rows, Gate()
            wait = gate.hold(lambda: None)

            def slow(n: int, rows: list[Any], real: Any = real, wait: Any = wait) -> bool:
                last: bool = real(n, rows)
                if n > 64:
                    wait()
                return last

            cursor._rows = slow  # type: ignore[method-assign]
            assert (await anext(cursor))["_id"] == 0
            await gate.wait_entered()
            listing = asyncio.ensure_future(cursor.to_list(length))
            await asyncio.sleep(0.02)
            gate.release.set()
            found = ids(await listing)
            assert found == list(range(1, 3000 if length is None else 501))
            assert trips[:3] == ["_fetch", "_fetch", "_collect"] and "_fetch" not in trips[2:]
            assert cursor.last_token == await _token(coll, found[-1])
            if length is not None:
                assert ids(await cursor.to_list(5)) == [501, 502, 503, 504, 505]
                assert (await anext(cursor))["_id"] == 506
        # What was fetched for a caller who was cancelled comes first.
        cursor, gate = coll.find(sort="_id"), Gate()
        cursor._rows = gate.hold(cursor._rows)  # type: ignore[method-assign]
        await cancel_while_held(asyncio.ensure_future(anext(cursor)), gate)
        assert ids(await cursor.to_list(100)) == list(range(100))
        assert ids(await cursor.to_list()) == list(range(100, 3000))


async def test_closing_waits_for_the_batch_that_is_read_ahead(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(300)])
        cursor = coll.find()
        real, gate = cursor._rows, Gate()
        slow = gate.hold(real)
        cursor._rows = lambda n, rows: (real if n == 64 else slow)(n, rows)  # type: ignore[method-assign]
        await anext(cursor)
        await gate.wait_entered()
        closing = asyncio.ensure_future(cursor.close())
        await asyncio.sleep(0.05)
        assert not closing.done()
        gate.release.set()
        await closing
        assert (await cluster.stats())["open_snapshots"] == 0
        assert [record async for record in cursor] == []


async def test_a_slow_reader_takes_none_of_the_time(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``timeout`` is about the work, not about what the program does with the records."""
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(1000)])

        def find(kind: str) -> Any:
            if kind == "find":
                return coll.find(timeout=0.5)
            return coll.aggregate([{"$match": {}}], timeout=0.5)

        for kind in ("find", "aggregate"):
            seen = 0
            async for _ in find(kind):
                seen += 1
                if seen == 1:
                    await asyncio.sleep(0.6)
            assert seen == 1000
        # Nor does a list that waits for a thread again and again.
        monkeypatch.setattr(aio_module, "_TRIP", 0.0)
        for kind in ("find", "aggregate"):
            cursor = find(kind)

            def late(most: int | None, real: Any = cursor._collect) -> Any:
                time.sleep(0.09)
                return real(most)

            cursor._collect = late
            assert len(await cursor.to_list()) == 1000


@pytest.mark.parametrize("trip", [0.0, 60.0])
async def test_a_list_of_everything(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch, trip: float
) -> None:
    """Its records come in lists, whoever began, and in as many trips as it takes."""
    monkeypatch.setattr(aio_module, "_TRIP", trip)
    trips = 0
    real = AsyncCursor._collect

    def collect(self: Any, most: int | None) -> Any:
        nonlocal trips
        trips += 1
        return real(self, most)

    monkeypatch.setattr(AsyncCursor, "_collect", collect)
    records = [{"_id": n, "a": n % 3} for n in range(3000)]
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many(records)
        assert await coll.find().to_list() == records
        assert (trips > 2) == (trip == 0)
        assert await coll.find({"a": 1}, skip=5, limit=700).to_list() == records[16:2116:3]
        assert await coll.find({"a": 7}).to_list() == []
        cursor = coll.find()
        assert await cursor.to_list(10) == records[:10]
        assert await cursor.to_list() == records[10:]
        cursor = coll.find()
        assert [await anext(cursor), *await cursor.to_list()] == records
        assert await cursor.to_list() == []
        with pytest.raises(InvalidOperation, match="order"):
            _ = cursor.last_token
        # Somebody can go on after each record of a list in order.
        page = coll.find(sort=("_id", -1), limit=100)
        assert await page.to_list() == records[:-101:-1]
        following = coll.find(sort=("_id", -1), after=page.last_token)
        assert await following.to_list() == records[-101::-1]


async def test_a_list_up_to_a_damaged_record(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(aio_module, "_TRIP", 0.0)
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(1000)])

        def damage() -> None:
            with cluster._sync._snapshot() as view:
                layout = coll._sync._layout(view)
                assert layout is not None
                [*_, (key, raw)] = view.scan(layout.tree)
            batch = WriteBatch()
            batch.put(layout.tree, key, raw + b"\0")
            cluster._sync._engine.commit(batch, None)

        await asyncio.to_thread(damage)
        cursor = coll.find()
        with pytest.raises(CorruptionError):
            await cursor.to_list()
        assert await cursor.to_list() == []
        cursor = coll.find()
        assert [await anext(cursor) for _ in range(999)] == [{"_id": n} for n in range(999)]
        with pytest.raises(CorruptionError):
            await anext(cursor)


async def test_the_work_for_all_batches_counts(
    open_cluster: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The clock stands still between them, and goes on with the next one."""
    for cursors in (Cursor, AggregationCursor):

        def slowly(self: Any, real: Any = cursors._execute) -> Any:
            for n, found in enumerate(real(self)):
                if isinstance(found, list):  # many records at once
                    time.sleep(0.1)
                elif n % 100 == 0:
                    time.sleep(0.04)
                yield found

        monkeypatch.setattr(cursors, "_execute", slowly)
    monkeypatch.setattr(aio_module, "_TRIP", 0.0)
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(3000)])
        for find in (
            lambda: coll.find(timeout=0.3),
            lambda: coll.aggregate([{"$match": {}}], timeout=0.3),
        ):
            with pytest.raises(ResourceLimitExceeded, match="time limit"):
                async for _ in find():
                    pass
            with pytest.raises(ResourceLimitExceeded, match="time limit"):
                await find().to_list()


async def test_cursors_of_a_closed_cluster(open_cluster: Opener) -> None:
    logged: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda loop, context: logged.append(context))
    cluster = await open_cluster()
    coll = cluster["db"]["c"]
    await coll.insert_many([{"_id": n} for n in range(1000)])
    stays, leaves = coll.find(sort="_id"), coll.find(sort="_id")
    for cursor in (stays, leaves):
        await anext(cursor)
        assert cursor._ahead is not None
        await asyncio.wait([cursor._ahead])  # the next batch of each is there
    await cluster.close()
    read = []

    async def read_all(cursor: AsyncCursor) -> None:
        async for record in cursor:
            read.append(record["_id"])

    with pytest.raises(InvalidOperation, match="closed"):
        await read_all(stays)
    assert read == list(range(1, 64 + 128))
    await read_all(stays)  # it is over
    assert len(read) == 63 + 128
    for _ in range(64):  # the batch after the next cannot be read
        await anext(leaves)
    await asyncio.sleep(0.01)
    del leaves
    gc.collect()
    assert logged == []


@pytest.mark.usefixtures("in_threads")
async def test_an_error_in_a_list_ends_the_cursor(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": i} for i in range(300)])
        for length in (None, 200):
            cursor = coll.find(timeout=0.000001)
            with pytest.raises(senorita.ResourceLimitExceeded, match="time limit"):
                await cursor.to_list(length)
            assert await cursor.to_list(length) == []
        # A caller who was cancelled does not take half of the records for all of them.
        cursor = coll.find(timeout=0.000001)
        gate = Gate()
        cursor._collect = gate.hold(cursor._collect)  # type: ignore[method-assign]
        await cancel_while_held(asyncio.ensure_future(cursor.to_list()), gate)
        with pytest.raises(senorita.ResourceLimitExceeded, match="time limit"):
            await anext(cursor)
        assert (await cluster.stats())["open_snapshots"] == 0


@pytest.mark.usefixtures("in_threads")
async def test_a_cursor_belongs_to_one_task(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": i} for i in range(300)])
        for name, read in (("_rows", "__anext__"), ("_collect", "to_list")):
            cursor = coll.find(sort="_id")
            gate = Gate()
            setattr(cursor, name, gate.hold(getattr(cursor, name)))
            first = asyncio.ensure_future(getattr(cursor, read)())
            await gate.wait_entered()
            for again in (cursor.__anext__, cursor.to_list):
                with pytest.raises(InvalidOperation, match="one task"):
                    await again()
            closing = asyncio.ensure_future(cursor.close())
            await asyncio.sleep(0.05)
            assert not closing.done()  # it waits for the one that reads
            gate.release.set()
            await closing
            if read == "to_list":
                assert len(await first) == 300
            else:
                with pytest.raises(StopAsyncIteration):
                    await first
            assert await cursor.to_list() == []
        assert (await cluster.stats())["open_snapshots"] == 0


async def test_a_timeout_arrives_after_the_work(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        real = coll._sync.insert_one

        def slow(record: Mapping[str, Any]) -> senorita.InsertOneResult:
            time.sleep(0.3)
            return real(record)

        coll._sync.insert_one = slow  # type: ignore[method-assign]
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await coll.insert_one({"_id": 1})
        del coll._sync.insert_one
        assert await coll.count() == 1


# --- backpressure -------------------------------------------------------------------------


@pytest.mark.usefixtures("in_threads")
async def test_backpressure_caps_operations_in_flight(open_cluster: Opener) -> None:
    async with open_cluster(max_concurrent_ops=2) as cluster:
        coll = cluster["db"]["c"]
        running = peak = 0
        lock = threading.Lock()
        real = coll._sync.count

        def counted(filter: Any = None, **options: Any) -> int:
            nonlocal running, peak
            with lock:
                running += 1
                peak = max(peak, running)
            time.sleep(0.02)
            with lock:
                running -= 1
            return real(filter, **options)

        coll._sync.count = counted  # type: ignore[method-assign]
        assert await asyncio.gather(*(coll.count() for _ in range(8))) == [0] * 8
        assert peak == 2  # capped, and run in parallel


def test_max_concurrent_ops_is_configurable() -> None:
    assert senorita.Config().max_concurrent_ops == 1024
    env = {"SENORITA_LIMITS__MAX_CONCURRENT_OPS": "8"}
    assert senorita.Config.load(env=env).max_concurrent_ops == 8
    with pytest.raises(senorita.ConfigurationError):
        senorita.Config(max_concurrent_ops=0)


# --- reads that need no thread ----------------------------------------------------------------


@pytest.fixture
def trips(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """What the threads were asked to do, by name."""
    made: list[str] = []
    real = Runner._make

    async def noted(self: Runner, call: _Call) -> Any:
        made.append("a trip")
        return await real(self, call)

    monkeypatch.setattr(Runner, "_make", noted)
    return made


async def without_a_trip(trips: list[str], ask: Callable[[], Any]) -> Any:
    """What ``ask()`` answers without a thread. On a busy machine, a small read can take
    long as well, so it has several tries."""
    for _ in range(10):
        trips.clear()
        answer = await ask()
        if not trips:
            return answer
    raise AssertionError("it asks a thread each time")


#: Reads of a few records.
SMALL_READS: dict[str, Callable[[AsyncCollection], Any]] = {
    "get": lambda c: c.get(3),
    "get nothing": lambda c: c.get(1000),
    "get by a condition": lambda c: c.get(t"n == 3"),
    "find_one": lambda c: c.find_one(F.n > 5, {"n": 1}, sort=[("n", -1)]),
    "count": lambda c: c.count(),
    "count some": lambda c: c.count(F.n > 5),
    "distinct": lambda c: c.distinct("city"),
    "to_list": lambda c: c.find(F.n > 5, sort=[("n", -1)]).to_list(),
    "to_list of some": lambda c: c.find(sort="n", limit=5).to_list(),
    "to_list without an order": lambda c: c.find(F.n > 5).to_list(),
    "to_list of any": lambda c: c.find(F.n > 5, skip=2, limit=5).to_list(),
    "aggregate": lambda c: c.aggregate(
        [{"$group": {"_id": "$city", "n": {"$sum": "$n"}}}]
    ).to_list(),
    "stages": lambda c: c.aggregate([{"$match": {"n": 3}}, {"$project": {"n": 1}}]).to_list(),
    "first": lambda c: c.where(t"n > 5").sort("-n").first(),
    "count words": lambda c: c.where(t"n > 5").count(),
    "sum": lambda c: c.sum("n"),
    "average": lambda c: c.average("n"),
    "min": lambda c: c.min("n"),
    "max": lambda c: c.limit(5).max("n"),
    "distinct words": lambda c: c.where(t"n > 5").distinct("city"),
    "groups": lambda c: c.group("city").count(),
    "sum of groups": lambda c: c.group("city").sum("n"),
    "average of groups": lambda c: c.group("city").average("n"),
    "min of groups": lambda c: c.group("city").min("n"),
    "max of groups": lambda c: c.group("city").max("n"),
    "distinct in groups": lambda c: c.group("city").distinct("n"),
}


async def test_small_reads_need_no_thread(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n, "n": n, "city": "ab"[n % 2]} for n in range(20)])
        await coll.create_index("n")
        for ask in SMALL_READS.values():  # once, so that the query is compiled and planned
            await ask(coll)

        async def loop_over() -> None:
            assert [r.n async for r in coll.where(t"n < 5").sort("n")] == [0, 1, 2, 3, 4]

        await without_a_trip(trips, loop_over)
        answers = {
            name: await without_a_trip(trips, lambda ask=ask: ask(coll))
            for name, ask in SMALL_READS.items()
        }
        before = (await cluster.metrics())["operations"]
        # The same as in a thread.
        trips.clear()

        async def refuse(self: Runner, read: Any, /, *args: Any) -> Any:
            raise NotAtOnce

        monkeypatch.setattr(Runner, "at_once", refuse)
        for name, ask in SMALL_READS.items():
            assert await ask(coll) == answers[name], name
        assert len(trips) == len(SMALL_READS)
        after = (await cluster.metrics())["operations"]
        counts = {kind: after[kind]["count"] - before[kind]["count"] for kind in after}
        assert sum(counts.values()) == len(SMALL_READS), counts


async def test_a_small_read_can_go_to_a_thread_at_any_moment(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each look into the engine can be the one that takes too long. Then a thread begins
    again, and nobody notices."""
    lists: dict[str, Callable[[AsyncCollection], Any]] = {
        f"{name} by {size}": lambda c, spec=spec, size=size: c.find(spec).batch_size(size).to_list()
        for name, spec in {
            "some": F.n > 5,
            "by a list": {"tags": trusted({"$in": [0, 1, 2]})},
            "by keys": {"_id": trusted({"$in": list(range(9))})},
            "for Python": {"tags.0": trusted({"$gt": 0})},  # a position in a list
        }.items()
        for size in (1, 4, 5)
    }
    loop = threading.get_ident()
    looks, late = 0, 0

    def look(self: Any, *args: Any, real: Any) -> Any:
        nonlocal looks
        if threading.get_ident() == loop and self.at_once:
            looks += 1
            if looks == late:
                raise NotAtOnce
        return real(self, *args)

    for snapshot, name in ((btree._ForLoop, "_live"), (memory._ForLoop, "_tree")):
        real = getattr(snapshot, name)
        monkeypatch.setattr(snapshot, name, functools.partialmethod(look, real=real))
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many(
            {"_id": n, "n": n, "city": "ab"[n % 2], "tags": [n % 3, n % 4]} for n in range(20)
        )
        await coll.create_index("n")
        await coll.create_index("tags")
        for name, ask in (SMALL_READS | lists).items():
            late = 0
            want = await ask(coll)
            for moment in itertools.count(1):
                for _ in range(50):
                    trips.clear()
                    looks, late = 0, moment
                    assert await ask(coll) == want, (name, moment)
                    if looks >= late or not trips:
                        break  # otherwise it went to a thread by itself: the computer is busy
                if looks < late:
                    break
                assert trips, (name, moment)
            assert moment > 2, name


async def test_large_reads_go_to_a_thread(open_cluster: Opener, trips: list[str]) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        records = [{"_id": n, "n": n, "g": n % 7, "text": "x" * 100} for n in range(5000)]
        await coll.insert_many(records)
        await coll.insert_one({"_id": "large", "text": "x" * 100_000})
        operations = (await cluster.metrics())["operations"]
        done = {name: kind["count"] for name, kind in operations.items()}
        for ask, answer in {
            lambda: coll.get("large"): {"_id": "large", "text": "x" * 100_000},
            lambda: coll.count(F.n >= 100): 4900,
            lambda: coll.find_one({"n": 4999}): records[4999],  # it reads all of them
            lambda: coll.sum("n"): sum(range(5000)),
            lambda: coll.group("g").count(): {None: 1}
            | {g: len(range(g, 5000, 7)) for g in range(7)},
            lambda: coll.find(F.n >= 0, sort=[("n", -1)], limit=1).to_list(): records[:-2:-1],
            lambda: coll.find(sort="_id").to_list(): [
                *records,
                {"_id": "large", "text": "x" * 100_000},
            ],
        }.items():
            for _ in range(3):
                trips.clear()
                assert await ask() == answer
                assert trips
        # Each one counts once, although it was begun twice.
        operations = (await cluster.metrics())["operations"]
        assert {name: kind["count"] - done[name] for name, kind in operations.items()} == {
            **dict.fromkeys(done, 0),
            "find": 12,
            "count": 3,
            "aggregate": 6,
        }
        assert all(kind["errors"] == 0 for kind in operations.values())
        assert (await cluster.stats())["open_snapshots"] == 0


async def test_the_first_batch_needs_no_thread(open_cluster: Opener, trips: list[str]) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n} for n in range(1000)])
        for find in (coll.find, lambda: coll.aggregate([{"$match": {}}])):
            async with find() as cursor:
                trips.clear()
                first = [await anext(cursor) for _ in range(2)]
                # The next batch is on its way: threads read on from the same snapshot.
                assert len(cursor._buffer) == 62
                assert cursor._ahead is not None
                await coll.delete_many(F._id >= 0)
                assert [*first, *[r async for r in cursor]] == [{"_id": n} for n in range(1000)]
                assert trips
                await coll.insert_many([{"_id": n} for n in range(1000)])

        async def three() -> AsyncCursor[Any]:
            cursor = coll.find(sort="_id")
            assert await cursor.to_list(3) == [{"_id": n} for n in range(3)]
            return cursor

        cursor = await without_a_trip(trips, three)
        assert not cursor._buffer  # no more than that was read
        assert (await cursor.explain()).returned == 1000  # by a thread, as it takes long
        assert await cursor.to_list() == [{"_id": n} for n in range(3, 1000)]
        assert cursor.last_token == await _token(coll, 999)
        pipeline = coll.aggregate([{"$match": {}}])
        assert len(await pipeline.to_list(3)) == 3
        assert (await pipeline.explain())["find"]["returned"] == 1000
        await pipeline.close()

        async def begin(size: int) -> AsyncCursor[Any]:
            cursor = coll.find().batch_size(size)
            assert await anext(cursor) == {"_id": 0}
            return cursor

        for size, first_ones in ((10, 10), (500, 64)):
            cursor = await without_a_trip(trips, lambda size=size: begin(size))
            assert len(cursor._buffer) == first_ones - 1
            assert [r async for r in cursor] == [{"_id": n} for n in range(1, 1000)]


async def test_a_thread_begins_again(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """What was tried on the event loop leaves nothing behind."""
    async with open_cluster(sort_memory_limit=95_000) as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n, "text": f"{n:0100}"} for n in range(900)])
        # They take 94,500 bytes. With the first 64 of them twice, it would be too much.
        pipeline = [
            {"$project": {"text": {"$concat": ["$text", ""]}}},
            {"$group": {"_id": None, "all": {"$push": "$text"}}},
        ]
        trips.clear()
        [group] = await coll.aggregate(pipeline).to_list()
        assert group["all"] == [f"{n:0100}" for n in range(900)]
        assert trips
        # A hint for an index looks at how much a query has read in the end.
        await coll.insert_many([{"_id": n, "text": "x" * 100} for n in range(900, 2000)])
        hints = cluster.sync._metrics.hints
        assert not hints._missing
        trips.clear()
        assert await coll.find({"text": f"{7:0100}"}).to_list() == [{"_id": 7, "text": f"{7:0100}"}]
        assert trips
        assert len(hints._missing) == 1


async def test_a_try_that_stops_does_not_count_for_a_plan(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """How many entries its queries go through decides how long a plan is kept."""
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n, "a": 1, "text": "x" * 200} for n in range(900)])
        await coll.create_index("a")
        for _ in range(3):
            trips.clear()
            assert len(await coll.find({"a": 1}).to_list()) == 900
            assert trips  # they are too large to be read at once
        kept = cluster.sync._plans.compiled(coll._sync._catalog_key, {"a": 1})._plans
        [(_, plan)] = kept.values()
        assert (plan.runs, plan.seen) == (3, 2700)
        monkeypatch.setattr(_plans, "_AT_ONCE", 10_000)  # otherwise, it is tried only once
        coll = cluster["db"]["d"]
        await coll.insert_many([{"_id": n, "a": 1, "n": -n} for n in range(2500)])
        for _ in range(3):
            trips.clear()
            assert len(await coll.find({"a": 1}, sort="n").to_list()) == 2500
            assert trips  # there are too many to be sorted at once
        kept = cluster.sync._plans.compiled(coll._sync._catalog_key, {"a": 1})._plans
        [(_, plan)] = kept.values()
        assert (plan.runs, plan.seen) == (3, 7500)


async def test_lookups_read_in_a_thread(open_cluster: Opener, trips: list[str]) -> None:
    async with open_cluster() as cluster:
        db = cluster["db"]
        await db.orders.insert_one({"_id": 1, "product": "Mug"})
        await db.products.insert_one({"_id": "Mug", "price": 5})
        lookup = {
            "from": "products",
            "localField": "product",
            "foreignField": "_id",
            "as": "found",
        }
        trips.clear()
        assert await db.orders.aggregate([{"$lookup": lookup}]).to_list() == [
            {"_id": 1, "product": "Mug", "found": [{"_id": "Mug", "price": 5}]}
        ]
        assert len(trips) == 1


async def test_handles_learn_the_key_and_quick_ones_only_read(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        await cluster["db"].create_collection("c", key="name")
        for ask in (lambda c: c.find().to_list(), lambda c: c.count()):
            coll = cluster["db"]["c"]
            assert coll._sync._key == "_id"
            await ask(coll)
            assert coll._sync._key == "name"
        quick = cluster["db"]._quick(coll._sync)
        assert quick is not None
        with pytest.raises(NotAtOnce):
            quick.insert_one({"name": "a"})


async def test_what_the_event_loop_does_not_wait_for(tmp_path: Path) -> None:
    """The disk, and a commit that takes long."""
    config = DISK_CONFIG.with_overrides(cache_size="1MiB")
    async with senorita.open_async(tmp_path / "c", create=True, config=config) as cluster:
        coll = cluster["db"]["c"]
        for start in range(0, 5000, 50):
            await coll.insert_many([{"_id": start + n, "text": "x" * 1000} for n in range(50)])
        misses = (await cluster.metrics())["cache"]["misses"]
        found = [await coll.get(n) for n in range(0, 5000, 50)]  # conftest: not on the loop
        assert [record["_id"] for record in found if record] == list(range(0, 5000, 50))
        assert (await cluster.metrics())["cache"]["misses"] > misses
    async with senorita.open_async() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_one({"_id": 1})
        ticks = 0
        with cluster.sync._engine._lock:  # type: ignore[attr-defined]
            reading = asyncio.ensure_future(coll.get(1))
            for ticks in range(5):  # noqa: B007
                await asyncio.sleep(0.01)
            assert not reading.done()
        assert await reading == {"_id": 1}
        assert ticks == 4


@pytest.mark.parametrize("many", [1, 2, 50])
async def test_who_reads_without_end_lets_others_go_on(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch, many: int
) -> None:
    """All who read share a part of each turn of the event loop."""
    # By a clock on which one can read 100 times in that part, on any computer.
    clock = itertools.count(0.0, _runner._TURN / 99.5)
    monkeypatch.setattr(_runner, "perf_counter", lambda: next(clock))
    for engine in (btree, memory):  # no read takes too long for the event loop
        monkeypatch.setattr(engine, "AT_ONCE", 60.0)
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_one({"_id": 1})

        async def shares() -> tuple[list[int], list[int], list[int]]:
            reads = [0] * many

            async def read_on(n: int) -> None:
                while True:
                    await coll.get(1)
                    reads[n] += 1

            async def turns(count: int) -> list[int]:
                """How often each one reads in so many turns."""
                before = reads.copy()
                for _ in range(count):
                    await asyncio.sleep(0)  # until each of them lets this go on
                return [new - old for new, old in zip(reads, before, strict=True)]

            readers = [asyncio.ensure_future(read_on(n)) for n in range(many)]
            try:
                first, later = await turns(1), await turns(10)
                for reader in readers[1:]:
                    reader.cancel()
                await turns(2)
                return first, later, await turns(10)
            finally:
                for reader in readers:
                    reader.cancel()
                await asyncio.gather(*readers, return_exceptions=True)

        first, later, alone = await without_a_trip(trips, shares)
        # In the first turn, nobody knows how many are still to come.
        assert first == [int(99.5 / n) + 1 for n in range(1, many + 1)]
        assert later == [10 * 100 // many] * many
        assert alone == [10 * 100] + [0] * (many - 1)  # it has all the time again


async def test_each_task_can_read_in_each_turn(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """However long the ones before it have read."""
    monkeypatch.setattr(_runner, "_TURN", 0.0)
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_one({"_id": 1})
        loop = asyncio.get_running_loop()
        turn = 0

        def next_turn() -> None:
            nonlocal turn, handle
            turn += 1
            handle = loop.call_soon(next_turn)

        async def read(times: int) -> list[int]:
            seen = []
            for _ in range(times):
                assert await coll.get(1) == {"_id": 1}
                seen.append(turn)
            return seen

        handle = loop.call_soon(next_turn)
        try:
            turns = await without_a_trip(
                trips, lambda: asyncio.gather(*(read(3) for _ in range(9)))
            )
        finally:
            handle.cancel()
        assert turns == [turns[0]] * 9  # all in the same ones
        first = turns[0][0]
        assert turns[0] == [first, first + 1, first + 2]


async def test_queries_that_usually_take_long_do_not_begin_on_the_event_loop(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_plans, "_AT_ONCE", 10)
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n, "n": n} for n in range(20)])
        few = coll.where(t"n >= 0").limit(5)
        many = coll.where(t"n >= 0").limit(15)
        for _ in range(5):
            assert await few.count() == 5
            trips.clear()
            assert await many.count() == 15
        assert trips
        assert await without_a_trip(trips, few.count) == 5


async def test_each_collection_has_its_own_handle_for_these_reads(
    open_cluster: Opener, trips: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(aio_module, "_QUICKS", 3)
    async with open_cluster() as cluster:
        names = [(db, name) for db in "ab" for name in "cd"]
        for db, name in names:
            await cluster[db][name].insert_one({"_id": db + name})
        for _ in range(3):
            for db, name in names:
                found = await without_a_trip(trips, cluster[db][name].find_one)
                assert found == {"_id": db + name}
        assert 0 < len(cluster.sync._at_once.kept) <= 3


async def test_functions_and_transactions_read_in_threads(
    open_cluster: Opener, trips: list[str]
) -> None:
    async with open_cluster() as cluster:
        db = cluster["db"]
        await db.c.insert_one({"_id": 1, "n": 1})

        @db.transaction
        async def add() -> Any:
            await db.c.where(_id=1).update(t"n += 1")
            return (await db.c.get(1)).n, await db.c.count(), await db.c.find().to_list()

        assert await add() == (2, 1, [{"_id": 1, "n": 2}])
        async with cluster.transaction() as txn:
            coll = txn["db"]["c"]
            await coll.insert_one({"_id": 2})
            trips.clear()
            assert await coll.get(2) == {"_id": 2}
            assert await coll.count() == 2
            assert len(await coll.find().to_list()) == 2
            assert len(trips) == 3
            assert await db.c.get(2) is None  # not committed yet
            assert len(trips) == 3


async def test_errors_of_reads_that_need_no_thread(open_cluster: Opener, trips: list[str]) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": n, "text": "a", "n": n + 1} for n in range(5)])
        with pytest.raises(ValidationError, match="refused"):
            await coll.find_one({"n": {"$nothing": 1}})
        with pytest.raises(ValidationError, match="is of type str"):
            await coll.sum("text")
        with pytest.raises(ValidationError):
            await coll.aggregate([{"$project": {"x": {"$add": ["$text", 1]}}}]).to_list()
        # The records before an error come first, as from a thread.
        await coll.insert_one({"_id": 5, "n": 0})

        async def until_the_error() -> None:
            cursor = coll.aggregate([{"$project": {"x": {"$divide": [1, "$n"]}}}])
            for n in range(5):
                assert await anext(cursor) == {"_id": n, "x": 1 / (n + 1)}
            with pytest.raises(ValidationError, match="zero"):
                await anext(cursor)
            assert [r async for r in cursor] == []

        await until_the_error()
        errors = {n: k["errors"] for n, k in (await cluster.metrics())["operations"].items()}
        assert errors["aggregate"] == 3
        await without_a_trip(trips, until_the_error)
    trips.clear()
    with pytest.raises(InvalidOperation, match="closed"):
        await coll.get(1)
    assert trips == []


async def test_a_program_s_database_opens_in_a_thread(
    monkeypatch: pytest.MonkeyPatch, trips: list[str]
) -> None:
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", ":memory:")
    db = main_module.AsyncMainDatabase(main_module.MainDatabase())
    try:
        assert await db.c.find().to_list() == []
        assert trips  # to open it
        await db.c.add(id=1)
        assert await without_a_trip(trips, lambda: db.c.get(1)) == {"id": 1}
        await db.close()
        assert await db.c.get(1) is None  # another database: it is in memory
    finally:
        await db.close()


# --- cursors ------------------------------------------------------------------------------


async def test_cursors_prefetch_and_tokens_mark_what_was_returned(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": i} for i in range(100)])
        cursor = coll.find(sort="_id").batch_size(10)
        first = [await cursor.__anext__() for _ in range(15)]
        assert cursor._ahead is not None  # the next batch is being fetched
        token = cursor.last_token

        def sync_token_after_15() -> str | None:
            with cluster.sync["db"]["c"].find(sort="_id") as sync:
                for _ in range(15):
                    next(sync)
                return sync.last_token

        # After the 15th record, not after what was fetched.
        assert token == await asyncio.to_thread(sync_token_after_15)
        assert token is not None
        rest = await coll.find(sort="_id").after(token).to_list()
        assert [d["_id"] for d in first + rest] == list(range(100))
        await cursor.close()
        assert (await cluster.stats())["open_snapshots"] == 0


async def test_cursor_rules(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": i} for i in range(5)])
        with pytest.raises(ValidationError, match="batch_size"):
            coll.find().batch_size(0)
        with pytest.raises(ValidationError):
            coll.find({"$bogus": 1})  # validated at once, as in the sync API
        async with coll.find() as cursor:
            await cursor.__anext__()
            with pytest.raises(InvalidOperation):
                cursor.limit(2)
            with pytest.raises(InvalidOperation):
                cursor.batch_size(2)
        assert [d async for d in cursor] == []  # closed
        plan = await coll.find({"_id": 3}).explain()
        assert plan.plan == "IDHACK"


async def test_aggregation_cursors(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        coll = cluster["db"]["c"]
        await coll.insert_many([{"_id": i, "k": i % 3} for i in range(90)])
        pipeline: list[dict[str, Any]] = [
            {"$group": {"_id": "$k", "n": {"$count": {}}}},
            {"$sort": {"_id": 1}},
        ]
        assert await coll.aggregate(pipeline).to_list() == [
            {"_id": 0, "n": 30},
            {"_id": 1, "n": 30},
            {"_id": 2, "n": 30},
        ]
        assert (await coll.aggregate(pipeline).explain())["stages"] == ["$group", "$sort"]
        async with coll.aggregate([{"$match": {}}]).batch_size(7) as cursor:
            assert (await cursor.__anext__())["_id"] == 0
        assert (await cluster.stats())["open_snapshots"] == 0


# --- transactions -------------------------------------------------------------------------


async def test_transactions_start_before_use(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        txn = cluster.transaction()
        assert not txn.active
        with pytest.raises(InvalidOperation, match="has not started"):
            txn["db"]
        assert await txn is txn
        assert txn.active
        await txn["db"]["c"].insert_one({"_id": 1})
        assert await cluster["db"]["c"].count() == 0  # not committed yet
        await txn.commit()
        assert not txn.active
        assert await cluster["db"]["c"].count() == 1
        await txn.rollback()  # over already: nothing to do
        # A block of one that has started goes on with it.
        txn = await cluster.transaction()
        await txn["db"]["c"].insert_one({"_id": 2})
        async with txn as same:
            assert same is txn and await txn["db"]["c"].count() == 2
        assert await cluster["db"]["c"].count() == 2


async def test_run_transaction_retries_conflicts(open_cluster: Opener) -> None:
    async with open_cluster() as cluster:
        accounts = cluster["bank"]["accounts"]
        await accounts.insert_one({"_id": "a", "balance": 0})
        attempts = 0

        async def deposit(txn: AsyncTransaction, amount: int) -> None:
            nonlocal attempts
            attempts += 1
            doc = await txn["bank"]["accounts"].find_one({"_id": "a"})
            assert doc is not None
            await asyncio.sleep(0.001)  # let the others read the same balance
            await txn["bank"]["accounts"].update_one(
                {"_id": "a"}, {"$set": {"balance": doc["balance"] + amount}}
            )

        await asyncio.gather(
            *(cluster.run_transaction(deposit, 1, max_retries=50) for _ in range(10))
        )
        assert await accounts.find_one({"_id": "a"}) == {"_id": "a", "balance": 10}
        assert attempts > 10  # some conflicted and ran again
        with pytest.raises(ValidationError, match="max_retries"):
            await cluster.run_transaction(deposit, 1, max_retries=-1)
