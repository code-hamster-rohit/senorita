"""Snapshot lifetimes: streaming cursors, max_txn_duration, cursor_idle_timeout,
background vacuum. And what a closed cluster leaves behind: nothing."""

from __future__ import annotations

import asyncio
import ctypes
import gc
import itertools
import shutil
import threading
import time
from collections.abc import Callable, Iterator
from ctypes import wintypes
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import F, InvalidOperation, StorageError, TransactionExpired
from senorita._client._maintenance import Lease
from senorita._config import Config

from ._clusters import wait_for
from .conftest import DISK_CONFIG, ENCRYPTED_CONFIG


def open_with(engine: str, tmp_path: Path, **limits: str) -> senorita.Cluster:
    if engine == "memory":
        return senorita.open_cluster(**limits)
    return senorita.open_cluster(
        tmp_path / "c", create=True, config=DISK_CONFIG.with_overrides(**limits)
    )


@pytest.fixture(params=["memory", "btree"])
def short_lived(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[senorita.Cluster]:
    """A cluster whose transactions expire after 0.3 s, and cursors after 0.3 s unread."""
    with open_with(
        request.param, tmp_path, max_txn_duration="300ms", cursor_idle_timeout="300ms"
    ) as c:
        yield c


def open_snapshots(cluster: senorita.Cluster) -> int:
    count: int = cluster.stats()["open_snapshots"]
    return count


def test_a_close_that_fails_ends_the_cursors(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i} for i in range(500)])
    close = type(cluster._engine).close

    def fails(engine: Any) -> None:
        close(engine)
        raise StorageError("the disk does not answer")

    monkeypatch.setattr(type(cluster._engine), "close", fails)
    records = iter(coll.all())
    for _ in range(5):
        next(records)
    with pytest.raises(StorageError, match="does not answer"):
        cluster.close()
    # At once, although it has read the next records already. (One for asyncio still
    # gives those that it has.)
    more = 1 if isinstance(cluster, senorita.Cluster) else 500
    with pytest.raises(InvalidOperation, match="cluster is closed"):
        list(itertools.islice(records, more))


def test_cursors_stream_one_snapshot_and_release_it(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i} for i in range(500)])  # several chunks
    cursor = coll.find(sort="_id")
    assert next(cursor)["_id"] == 0
    assert open_snapshots(cluster) == 1
    # Writes after the cursor started, ahead of it and behind it, are not seen.
    coll.delete_many(F._id >= 400)
    coll.insert_many([{"_id": i} for i in range(1000, 1100)])
    assert [d["_id"] for d in cursor] == list(range(1, 500))
    assert open_snapshots(cluster) == 0  # exhausted: released

    closed = coll.find()
    next(closed)
    closed.close()
    forgotten = coll.find()
    next(forgotten)
    del forgotten

    # Released once the garbage collector frees it. Through the async API
    # that waits until the batch it started fetching ahead has arrived: on
    # the free-threaded build, this thread can get here first.
    def released() -> bool:
        gc.collect()
        return open_snapshots(cluster) == 0

    wait_for(released)


@pytest.mark.parametrize("kind", ["find", "aggregate"])
def test_closing_releases_at_once_whichever_thread_closes(
    cluster: senorita.Cluster, kind: str
) -> None:
    """A cursor iterated in one thread and closed in another releases its
    snapshot in ``close()``, while the first thread is still alive. (On the
    free-threaded build, freeing an object another thread created may wait
    for that thread; the async API iterates in pool threads and closes on the
    event loop.)"""
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i} for i in range(1000)])  # more than the first batches
    cursor = coll.find() if kind == "find" else coll.aggregate([{"$match": {}}])
    started, finish = threading.Event(), threading.Event()

    def iterate() -> None:
        next(cursor)
        started.set()
        finish.wait(10)  # alive, but idle

    thread = threading.Thread(target=iterate)
    thread.start()
    try:
        assert started.wait(10)
        assert open_snapshots(cluster) == 1
        cursor.close()
        assert open_snapshots(cluster) == 0
    finally:
        finish.set()
        thread.join()


def test_a_limit_reads_only_what_it_needs(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i, "n": i % 10} for i in range(3000)])
    coll.create_index("n")
    assert coll.find(limit=3).explain().records_examined <= 64
    plan = coll.find({"n": 7}, limit=2).explain()
    assert (plan.plan, plan.records_examined) == ("IXSCAN", 2)


def test_transactions_expire(short_lived: senorita.Cluster) -> None:
    txn = short_lived.transaction()
    txn["db"]["c"].insert_one({"_id": 1})
    time.sleep(0.4)
    with pytest.raises(TransactionExpired, match="max_txn_duration"):
        txn["db"]["c"].insert_one({"_id": 2})
    with pytest.raises(TransactionExpired):
        txn.commit()
    assert not txn.active
    assert short_lived["db"]["c"].count() == 0  # rolled back


def test_transactions_expire_even_in_use(short_lived: senorita.Cluster) -> None:
    txn = short_lived.transaction()
    coll = txn["db"]["c"]

    def keep_using() -> None:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            coll.insert_one({})
            time.sleep(0.02)

    # The limit counts from the start, however busy the transaction is.
    with pytest.raises(TransactionExpired, match="max_txn_duration"):
        keep_using()
    assert not txn.active


def test_forgotten_cursors_expire(short_lived: senorita.Cluster) -> None:
    coll = short_lived["db"]["c"]
    coll.insert_many([{"_id": i} for i in range(500)])
    cursor = coll.find(sort="_id")
    next(cursor)
    assert open_snapshots(short_lived) == 1
    # The maintenance thread expires it, so it no longer pins old versions.
    wait_for(lambda: open_snapshots(short_lived) == 0)
    assert short_lived.stats()["oldest_snapshot_age"] is None
    # It fails at once, although it already holds the next records.
    with pytest.raises(TransactionExpired, match="cursor_idle_timeout"):
        next(cursor)


@pytest.mark.parametrize("engine", ["memory", "btree"])
def test_cursors_being_read_stay_open(engine: str, tmp_path: Path) -> None:
    # Unread for a second, a cursor expires; a transaction lasts 0.3 s at most.
    limits = {"cursor_idle_timeout": "1s", "max_txn_duration": "300ms"}
    with open_with(engine, tmp_path, **limits) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": i} for i in range(500)])
        cursor = coll.find(sort="_id")
        seen = [next(cursor)["_id"]]
        end = time.monotonic() + 1.6  # longer than the timeout plus a maintenance round
        while time.monotonic() < end:
            seen.append(next(cursor)["_id"])
            time.sleep(0.02)
        assert open_snapshots(cluster) == 1
        seen += [doc["_id"] for doc in cursor]  # reads on from the same snapshot
        assert seen == list(range(500))


def test_lease_rules() -> None:
    config = Config(max_txn_duration=60, cursor_idle_timeout=600)
    operation, transaction, cursor = Lease("operation"), Lease("transaction"), Lease("cursor")
    start = cursor.taken
    # A single operation's snapshot ends with the call: it never expires.
    assert operation.tick(operation.taken + 10**6, config) is None
    # A transaction's expires max_txn_duration after it was taken, used or not.
    transaction.read = True
    assert transaction.tick(transaction.taken + 59, config) is None
    assert "max_txn_duration (60s)" in str(transaction.tick(transaction.taken + 61, config))
    # A cursor's expires once unread for cursor_idle_timeout; reads are
    # noticed at the next round, which then counts as the time of the read.
    cursor.read = True
    assert cursor.tick(start + 500, config) is None
    assert (cursor.read, cursor.used) == (False, start + 500)
    assert cursor.tick(start + 1000, config) is None
    assert "cursor_idle_timeout (600s)" in str(cursor.tick(start + 1101, config))


def test_stats_report_the_oldest_snapshot(cluster: senorita.Cluster) -> None:
    assert cluster.stats()["oldest_snapshot_age"] is None
    with cluster.transaction():
        time.sleep(0.05)
        stats = cluster.stats()
        assert stats["open_snapshots"] == 1
        assert stats["oldest_snapshot_age"] >= 0.05
    assert cluster.stats()["maintenance_error"] is None


def test_vacuum_runs_in_the_background(tmp_path: Path) -> None:
    with senorita.open_cluster(tmp_path / "c", create=True, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_one({"_id": 1, "n": 0})
        for _ in range(50):
            coll.update_one({"_id": 1}, {"$inc": {"n": 1}})
        # A complete pass after the last commit leaves nothing for an
        # explicit vacuum to remove.
        wait_for(lambda: cluster._maintenance.vacuumed_at == cluster._commits)
        core = cluster._engine._core  # type: ignore[attr-defined]
        removed = 0
        while True:
            report = core.vacuum()
            removed += report["removed"]
            if report["finished"]:
                break
        assert removed == 0
        assert coll.find_one({"_id": 1}) == {"_id": 1, "n": 50}


def test_closing_stops_the_maintenance_thread(tmp_path: Path) -> None:
    cluster = senorita.open_cluster(tmp_path / "c", create=True, config=DISK_CONFIG)
    thread = cluster._maintenance
    assert thread.is_alive()
    cluster.close()
    assert not thread.is_alive()
    # An unclosed cluster that is garbage-collected stops its thread too.
    other = senorita.open_cluster()
    thread = other._maintenance
    del other
    gc.collect()
    wait_for(lambda: not thread.is_alive())


def open_handles() -> int:
    """How many files, threads and other objects of Windows this process holds."""
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    count = wintypes.DWORD()
    assert kernel32.GetProcessHandleCount(kernel32.GetCurrentProcess(), ctypes.byref(count))
    return count.value


def _use(path: Path) -> None:
    """What opens files and starts threads, some of it given up half way."""
    copy, again = path.with_name("copy"), path.with_name("again")
    with senorita.open_cluster(path, create=True, config=ENCRYPTED_CONFIG) as cluster:
        people = cluster["shop"]["people"]
        people.insert_many([{"n": n} for n in range(1000)])
        next(iter(people.find({})))
        with pytest.raises(senorita.ClusterLockedError):
            senorita.open_cluster(path)
        cluster.backup(copy)
        cluster.compact()
    senorita.restore(copy, again, encryption=senorita.Encryption("env"))
    with senorita.open_cluster(again, config=ENCRYPTED_CONFIG) as cluster:
        assert cluster["shop"]["people"].count({}) == 1000


def _use_with_asyncio(path: Path) -> None:
    async def use() -> None:
        async with await senorita.open_async(path, create=True, config=DISK_CONFIG) as cluster:
            people = cluster["shop"]["people"]
            await people.insert_many([{"n": n} for n in range(1000)])
            await anext(aiter(people.find({})))

    asyncio.run(use())


@pytest.mark.parametrize("use", [_use, _use_with_asyncio])
def test_a_closed_cluster_leaves_nothing_open(use: Callable[[Path], None], tmp_path: Path) -> None:
    def rounds(number: int) -> tuple[int, int]:
        for _ in range(number):
            use(tmp_path / "all" / "cluster")
            shutil.rmtree(tmp_path / "all")  # Windows refuses if a file is open
        gc.collect()
        return open_handles(), threading.active_count()

    handles, threads = rounds(3)  # what Python and Windows keep for themselves is there now
    handles_later, threads_later = rounds(8)
    assert handles_later < handles + 8
    assert threads_later <= threads
