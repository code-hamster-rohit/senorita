"""The asyncio API: what the shared suite (the async variants of the
``cluster`` fixture) cannot show. ``async def`` tests run in debug mode, and a
storage engine call on the event loop's thread, or a callback that blocks the
loop, fails them (see conftest)."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import threading
import time
from collections.abc import AsyncIterator, Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import InvalidOperation, ValidationError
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

from ._async_bridge import blocked, gather_gradually, run_in_debug_loop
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
