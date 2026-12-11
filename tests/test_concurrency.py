"""Thread safety: atomic single-record operations and snapshot reads."""

from __future__ import annotations

import threading
from collections.abc import Callable

import senorita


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
