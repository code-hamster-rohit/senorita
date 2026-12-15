"""Thread safety: single operations, transactions, snapshot reads and online index builds."""

from __future__ import annotations

import random
import threading
from collections.abc import Callable

import senorita
from senorita import F

from .test_indexes import assert_consistent


def run_threads(count: int, target: Callable[[int], None]) -> None:
    errors: list[BaseException] = []

    def wrapper(i: int) -> None:
        try:
            target(i)
        except BaseException as exc:  # surface failures from worker threads
            errors.append(exc)

    threads = [threading.Thread(target=wrapper, args=(i,)) for i in range(count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors


def test_concurrent_increments_are_not_lost(coll: senorita.Collection) -> None:
    coll.insert_one({"_id": "counter", "n": 0})

    def work(_: int) -> None:
        for _ in range(200):
            coll.update_one({"_id": "counter"}, {"$inc": {"n": 1}})

    run_threads(8, work)
    assert coll.find_one({"_id": "counter"}) == {"_id": "counter", "n": 1600}


def test_concurrent_inserts_and_unique_ids(coll: senorita.Collection) -> None:
    def work(i: int) -> None:
        coll.insert_many([{"worker": i, "seq": s} for s in range(100)])

    run_threads(8, work)
    docs = coll.find().to_list()
    assert len(docs) == 800
    assert len({d["_id"] for d in docs}) == 800


def test_same_id_from_many_threads_inserts_once(coll: senorita.Collection) -> None:
    wins: list[int] = []

    def work(i: int) -> None:
        try:
            coll.insert_one({"_id": "only-one", "by": i})
            wins.append(i)
        except senorita.DuplicateKeyError:
            pass

    run_threads(16, work)
    assert len(wins) == 1
    assert coll.count() == 1


def test_readers_never_see_half_a_batch(coll: senorita.Collection) -> None:
    # insert_many and update_many are atomic batches, and cursors read snapshots,
    # so a reader always sees whole batches: counts stay multiples of 10 and every
    # batch carries one consistent version number.
    coll.insert_one({"_id": "seed", "batch": -1})
    stop = threading.Event()

    def writer(_: int) -> None:
        try:
            for b in range(150):
                coll.insert_many([{"batch": b, "version": 0} for _ in range(10)])
                coll.update_many({"batch": b}, {"$set": {"version": 1}})
        finally:
            stop.set()

    def reader(_: int) -> None:
        while not stop.is_set():
            docs = [d for d in coll.find() if d["_id"] != "seed"]
            assert len(docs) % 10 == 0, len(docs)
            versions: dict[int, set[int]] = {}
            for d in docs:
                versions.setdefault(d["batch"], set()).add(d["version"])
            assert all(len(v) == 1 for v in versions.values()), versions

    writer_thread = threading.Thread(target=writer, args=(0,))
    writer_thread.start()
    run_threads(3, reader)
    writer_thread.join()
    assert coll.count() == 1 + 150 * 10


def run_with_readers(
    writers: int,
    write: Callable[[int], None],
    readers: int,
    read: Callable[[], None],
) -> None:
    """Run writer threads to completion while reader threads loop; any error fails."""
    stop = threading.Event()

    def reader(_: int) -> None:
        while not stop.is_set():
            read()

    errors: list[BaseException] = []

    def guarded(target: Callable[[int], None], i: int) -> None:
        try:
            target(i)
        except BaseException as exc:
            errors.append(exc)

    reader_threads = [threading.Thread(target=guarded, args=(reader, i)) for i in range(readers)]
    for t in reader_threads:
        t.start()
    try:
        run_threads(writers, write)
    finally:
        stop.set()
        for t in reader_threads:
            t.join()
    assert not errors, errors


def test_concurrent_transfers_keep_every_snapshot_consistent(cluster: senorita.Cluster) -> None:
    accounts = cluster["bank"]["accounts"]
    accounts.create_index("balance")
    n = 6
    accounts.insert_many([{"_id": i, "balance": 100} for i in range(n)])

    def transfer(txn: senorita.Transaction, src: int, dst: int, amount: int) -> None:
        mine = txn["bank"]["accounts"]
        if mine.find_one({"_id": src})["balance"] >= amount:  # type: ignore[index]
            mine.update_one({"_id": src}, {"$inc": {"balance": -amount}})
            mine.update_one({"_id": dst}, {"$inc": {"balance": amount}})

    def write(seed: int) -> None:
        rng = random.Random(seed)
        for _ in range(40):
            src, dst = rng.sample(range(n), 2)
            cluster.run_transaction(transfer, src, dst, rng.randint(1, 30), max_retries=10_000)

    def read() -> None:
        # Single reads and reads in a transaction both see whole transfers only.
        assert sum(d["balance"] for d in accounts.find()) == n * 100
        with cluster.transaction() as txn:
            mine = txn["bank"]["accounts"]
            assert sum(d["balance"] for d in mine.find(F.balance >= 0)) == n * 100

    run_with_readers(4, write, 2, read)
    assert sum(d["balance"] for d in accounts.find()) == n * 100
    assert_consistent(accounts)


def test_one_unique_value_from_many_threads_is_inserted_once(cluster: senorita.Cluster) -> None:
    users = cluster["app"]["users"]
    users.create_index("email", unique=True)
    wins: list[int] = []

    def work(i: int) -> None:
        try:
            users.insert_one({"email": "same@example.com", "by": i})
            wins.append(i)
        except senorita.DuplicateKeyError:
            pass

    run_threads(12, work)
    assert len(wins) == 1
    assert users.count() == 1
    assert_consistent(users)


def test_indexes_are_built_online_while_writes_go_on(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many(
        [{"_id": i, "n": i % 40, "tags": [i % 3], "email": f"seed-{i}"} for i in range(1500)]
    )
    stop = threading.Event()
    errors: list[BaseException] = []

    def writer(seed: int) -> None:
        rng = random.Random(seed)
        try:
            while not stop.is_set():
                key = rng.randrange(2000)
                roll = rng.random()
                if roll < 0.4:
                    coll.update_one({"_id": key}, {"$set": {"n": rng.randrange(40)}})
                elif roll < 0.6:
                    coll.delete_one({"_id": key})
                elif roll < 0.8:
                    coll.update_one({"_id": key}, {"$push": {"tags": rng.randrange(5)}})
                else:
                    coll.insert_one({"n": rng.randrange(40), "email": f"{seed}-{rng.random()}"})
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    try:
        coll.create_index("n")
        coll.create_index("tags")  # multikey
        coll.create_index("email", unique=True)
    finally:
        stop.set()
        for t in threads:
            t.join()
    assert not errors, errors
    assert [i["name"] for i in coll.list_indexes()] == ["_id_", "n_1", "tags_1", "email_1"]
    assert_consistent(coll)
    for filter in ({"n": 7}, {"tags": 4}, F.n >= 30):
        indexed = [d["_id"] for d in coll.find(filter)]
        scanned = {d["_id"] for d in coll.find(filter).hint("$natural")}
        assert len(indexed) == len(scanned) and set(indexed) == scanned, filter
