"""Senorita benchmark harness (plan section 9.3).

Runs the same workloads on:

* ``senorita-btree``  the durable on-disk engine (every commit durable when
                      it returns; concurrent commits share syncs)
* ``senorita-btree-relaxed`` the same engine with ``durability="relaxed"``:
                      commits return once written and are synced every
                      100 ms (a process crash loses nothing, a power loss
                      up to about 100 ms)
* ``senorita-btree-encrypted`` the durable engine on an encrypted cluster
* ``senorita-memory`` the in-memory engine (the Python query layer alone)
* ``sqlite``          stdlib sqlite3, records stored as JSON text, secondary
                      indexes as expression indexes on json_extract(...);
                      WAL mode with synchronous=FULL, i.e. fsync on every
                      commit, matching Senorita's default durability
* ``sqlite-normal``   the same with synchronous=NORMAL: in WAL mode, commits
                      survive a process crash but not a power loss, the
                      same trade as Senorita's relaxed mode

``--others`` adds MongoDB, LMDB and TinyDB, as far as they are installed
(see ``others.py``).

The "concurrent inserts" workloads run single-record durable inserts from
several threads at once: Senorita's threads share one cluster (group commit
lets their commits share syncs), SQLite's each have their own connection.

The "mixed:" workloads are those of YCSB: eight threads read and update single
records for a while, a few records much more often than the others (zipfian).

The "features:" workloads are Senorita's alone: what else a program does with it,
and the words of the simple syntax. Together with the others they also are what
the profile-guided build is trained with (``pgo.py``).

The "async:" workloads repeat some of them through Senorita's asyncio API
(``senorita.open_async``), on a fresh cluster loaded the same way: each
operation awaited in a running event loop, as a request handler would, and
inserts from many tasks of one event loop at once.

The "uncached:" workloads show what reading a page costs, with and without
encryption: the cluster is opened again with a cache of 1 MiB, less than its
data. The operating system still has the files in memory, so the disk itself
is not measured.

Usage::

    python benchmarks/bench.py                 # default size
    python benchmarks/bench.py --size 50000 --json results.json
    python benchmarks/bench.py --quick         # tiny run (smoke test)
    python benchmarks/bench.py --others --mongod C:/mongodb/bin/mongod.exe
    python benchmarks/bench.py --only senorita-btree --only sqlite

Every result reports throughput and p50/p99 latency per operation. Run on an
idle machine, on a local (not cloud-synced) disk; results vary with hardware,
OS and file system, so always publish them together with the environment.
"""

from __future__ import annotations

import argparse
import asyncio
import functools
import io
import itertools
import json
import os
import platform
import random
import sqlite3
import statistics
import sys
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from fnmatch import fnmatch
from pathlib import Path
from typing import Any, Protocol

import others

import senorita
from senorita import F

CITIES = ["Pune", "Goa", "Delhi", "Mumbai", "Chennai", "Kolkata", "Jaipur", "Agra"]
#: Thread counts of the concurrent insert workloads.
CONCURRENT_THREADS = (2, 4, 8, 16)
#: Task counts of the async concurrent insert workloads (one event loop).
CONCURRENT_TASKS = (4, 16, 64)
#: Threads of the mixed workloads.
MIXED_THREADS = 8
#: The share of reads, and what else a thread does: an update in one call, or a
#: transaction that reads the record and stores another.
MIXES = {
    "mixed: 50% reads, 50% updates (YCSB A)": (0.5, "increment"),
    "mixed: 95% reads, 5% updates (YCSB B)": (0.95, "increment"),
    "mixed: only reads (YCSB C)": (1.0, "increment"),
    "mixed: 50% read-modify-write (YCSB F)": (0.5, "change"),
}


def make_record(i: int, rng: random.Random) -> dict[str, Any]:
    return {
        "_id": i,
        "name": f"user{i:08d}",
        "age": rng.randint(18, 90),
        "city": rng.choice(CITIES),
        "score": round(rng.random() * 1000, 3),
        "tags": rng.sample(["a", "b", "c", "d", "e"], rng.randint(0, 3)),
        "bio": "x" * rng.randint(20, 200),
    }


# --- systems under test -----------------------------------------------------------------


class Worker(Protocol):
    """What one of several threads does."""

    def insert_one(self, record: dict[str, Any]) -> None: ...
    def get(self, rid: int) -> Any: ...
    def increment(self, rid: int) -> None: ...
    def change(self, rid: int) -> None: ...


class System(Protocol):
    name: str

    def bulk_insert(self, records: list[dict[str, Any]]) -> None: ...
    def insert_one(self, record: dict[str, Any]) -> None: ...
    def worker(self) -> Worker | None:
        """For one more thread, or ``None`` if only one can use it."""

    def create_indexes(self) -> None: ...
    def get(self, rid: int) -> Any: ...
    def increment(self, rid: int) -> None: ...
    def delete(self, rid: int) -> None: ...
    def by_city(self, city: str) -> int: ...
    def age_range(self, low: int) -> int: ...
    def scan_filter(self, threshold: float) -> int: ...
    def top_scores(self) -> int: ...
    def group_by_city(self) -> int: ...
    def close(self) -> None: ...


#: What a thread does, given its worker.
Calls = Callable[[Worker], Iterable[Callable[[], Any]]]


class SenoritaSystem:
    def __init__(self, name: str, cluster: senorita.Cluster) -> None:
        self.name = name
        self.cluster = cluster
        self.coll = cluster["bench"]["people"]

    def bulk_insert(self, records: list[dict[str, Any]]) -> None:
        self.coll.insert_many(records)

    def insert_one(self, record: dict[str, Any]) -> None:
        self.coll.insert_one(record)

    def worker(self) -> Worker:
        return self  # its threads share the cluster

    def create_indexes(self) -> None:
        self.coll.create_index("city")
        self.coll.create_index("age")

    def get(self, rid: int) -> Any:
        return self.coll.find_one({"_id": rid})

    def increment(self, rid: int) -> None:
        self.coll.update_one({"_id": rid}, {"$inc": {"age": 1}})

    def change(self, rid: int) -> None:
        def work(txn: senorita.Transaction) -> None:
            people = txn["bench"]["people"]
            record = people.find_one({"_id": rid})
            assert record is not None
            people.replace_one({"_id": rid}, {**record, "age": record["age"] + 1})

        self.cluster.run_transaction(work, max_retries=1000)

    def delete(self, rid: int) -> None:
        self.coll.delete_one({"_id": rid})

    def by_city(self, city: str) -> int:
        return len(self.coll.find({"city": city}).to_list())

    def age_range(self, low: int) -> int:
        return len(self.coll.find(F.age >= low, sort=[("age", 1)], limit=50).to_list())

    def scan_filter(self, threshold: float) -> int:
        return len(self.coll.find(F.score > threshold).to_list())

    def top_scores(self) -> int:
        return len(self.coll.find(sort=[("score", -1)], limit=20).to_list())

    def group_by_city(self) -> int:
        out = self.coll.aggregate(
            [{"$group": {"_id": "$city", "n": {"$count": {}}, "avg": {"$avg": "$score"}}}]
        ).to_list()
        return len(out)

    def close(self) -> None:
        self.cluster.close()


class _SqliteConnection:
    """Each thread has its own: SQLite connections are not shared."""

    def __init__(self, path: Path, synchronous: str) -> None:
        # Used by one thread only, though perhaps created on another.
        self.db = sqlite3.connect(path, isolation_level=None, timeout=60, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        # FULL syncs every commit; NORMAL, in WAL mode, only at checkpoints.
        self.db.execute(f"PRAGMA synchronous={synchronous}")

    @contextmanager
    def _txn(self) -> Iterator[None]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        self.db.execute("COMMIT")

    def insert_one(self, record: dict[str, Any]) -> None:
        with self._txn():
            self.db.execute(
                "INSERT INTO people (id, body) VALUES (?, ?)", (record["_id"], json.dumps(record))
            )

    def get(self, rid: int) -> Any:
        row = self.db.execute("SELECT body FROM people WHERE id = ?", (rid,)).fetchone()
        return json.loads(row[0]) if row else None

    def increment(self, rid: int) -> None:
        with self._txn():
            self.db.execute(
                "UPDATE people SET body = json_set(body, '$.age', json_extract(body, '$.age') + 1) "
                "WHERE id = ?",
                (rid,),
            )

    def change(self, rid: int) -> None:
        with self._txn():
            record = self.get(rid)
            body = json.dumps({**record, "age": record["age"] + 1})
            self.db.execute("UPDATE people SET body = ? WHERE id = ?", (body, rid))

    def delete(self, rid: int) -> None:
        with self._txn():
            self.db.execute("DELETE FROM people WHERE id = ?", (rid,))

    def close(self) -> None:
        self.db.close()


class SqliteSystem(_SqliteConnection):
    def __init__(self, path: Path, synchronous: str = "FULL") -> None:
        super().__init__(path, synchronous)
        self.name = "sqlite" if synchronous == "FULL" else f"sqlite-{synchronous.lower()}"
        self.path = path
        self.synchronous = synchronous
        self.db.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")

    def bulk_insert(self, records: list[dict[str, Any]]) -> None:
        with self._txn():
            self.db.executemany(
                "INSERT INTO people (id, body) VALUES (?, ?)",
                [(r["_id"], json.dumps(r)) for r in records],
            )

    def worker(self) -> Worker:
        return _SqliteConnection(self.path, self.synchronous)

    def create_indexes(self) -> None:
        self.db.execute("CREATE INDEX people_city ON people (json_extract(body, '$.city'))")
        self.db.execute("CREATE INDEX people_age ON people (json_extract(body, '$.age'))")

    def by_city(self, city: str) -> int:
        rows = self.db.execute(
            "SELECT body FROM people WHERE json_extract(body, '$.city') = ?", (city,)
        ).fetchall()
        return len([json.loads(r[0]) for r in rows])

    def age_range(self, low: int) -> int:
        rows = self.db.execute(
            "SELECT body FROM people WHERE json_extract(body, '$.age') >= ? "
            "ORDER BY json_extract(body, '$.age'), id LIMIT 50",
            (low,),
        ).fetchall()
        return len([json.loads(r[0]) for r in rows])

    def scan_filter(self, threshold: float) -> int:
        rows = self.db.execute(
            "SELECT body FROM people WHERE json_extract(body, '$.score') > ?", (threshold,)
        ).fetchall()
        return len([json.loads(r[0]) for r in rows])

    def top_scores(self) -> int:
        rows = self.db.execute(
            "SELECT body FROM people ORDER BY json_extract(body, '$.score') DESC, id LIMIT 20"
        ).fetchall()
        return len([json.loads(r[0]) for r in rows])

    def group_by_city(self) -> int:
        rows = self.db.execute(
            "SELECT json_extract(body, '$.city'), count(*), avg(json_extract(body, '$.score')) "
            "FROM people GROUP BY 1"
        ).fetchall()
        return len(rows)


# --- measurement --------------------------------------------------------------------------


@dataclass
class Result:
    system: str
    workload: str
    run: int
    ops: int
    seconds: float
    ops_per_sec: float
    p50_us: float
    p99_us: float


@dataclass
class Report:
    environment: dict[str, Any]
    settings: dict[str, Any]
    results: list[Result] = field(default_factory=list)


#: Seconds after which a workload makes no more calls. Only TinyDB needs as long.
PATIENCE = 20.0


def measure(
    system: str, workload: str, calls: Iterable[Callable[[], Any]], per_op: int = 1
) -> Result:
    """Time each call; ``per_op`` records per call (for throughput of batches)."""
    latencies: list[float] = []
    start = time.perf_counter()
    for call in calls:
        t0 = time.perf_counter_ns()
        call()
        latencies.append((time.perf_counter_ns() - t0) / 1000)
        if time.perf_counter() - start > PATIENCE:
            break
    seconds = time.perf_counter() - start
    return _result(system, workload, latencies, seconds, len(latencies) * per_op)


def measure_threads(sut: System, workload: str, calls: list[Calls]) -> Result | None:
    """The calls of each thread, all threads at once."""
    workers = [sut.worker() for _ in calls]
    if None in workers:
        return None
    latencies: list[list[float]] = [[] for _ in calls]
    errors: list[BaseException] = []
    start_line = threading.Barrier(len(calls) + 1)

    def work(n: int) -> None:
        mine, took = workers[n], latencies[n]
        start_line.wait()
        try:
            for call in calls[n](mine):
                t0 = time.perf_counter_ns()
                call()
                took.append((time.perf_counter_ns() - t0) / 1000)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=work, args=(n,)) for n in range(len(calls))]
    for thread in threads:
        thread.start()
    start_line.wait()
    start = time.perf_counter()
    for thread in threads:
        thread.join()
    seconds = time.perf_counter() - start
    for worker in workers:
        if worker is not sut:
            worker.close()  # type: ignore[union-attr]
    if errors:
        raise errors[0]
    every = [x for share in latencies for x in share]
    return _result(sut.name, workload, every, seconds, len(every))


def inserts(records: list[dict[str, Any]]) -> Calls:
    return lambda worker: (functools.partial(worker.insert_one, record) for record in records)


def mix(name: str, size: int, seconds: float, seed: int) -> list[Calls]:
    """For each thread, the calls of one of the ``MIXES``, for so many seconds."""
    reads, other = MIXES[name]
    rng = random.Random(seed)
    ids = rng.sample(range(size), size)  # so that the popular ones are anywhere
    popular = list(itertools.accumulate(1 / rank**0.99 for rank in range(1, size + 1)))

    def of_a_thread(seed: int) -> Calls:
        rng = random.Random(seed)
        chosen = rng.choices(ids, cum_weights=popular, k=10_000)
        kinds = [rng.random() < reads for _ in range(9_973)]  # another pair each time around

        def calls(worker: Worker) -> Iterator[Callable[[], Any]]:
            end = time.perf_counter() + seconds
            change = getattr(worker, other)
            for rid, read in zip(itertools.cycle(chosen), itertools.cycle(kinds), strict=False):
                if time.perf_counter() > end:
                    return
                yield functools.partial(worker.get if read else change, rid)

        return calls

    return [of_a_thread(rng.randrange(2**32)) for _ in range(MIXED_THREADS)]


def _result(system: str, workload: str, latencies: list[float], seconds: float, ops: int) -> Result:
    latencies = sorted(latencies)
    p99 = latencies[min(len(latencies) - 1, int(len(latencies) * 0.99))]
    return Result(
        system=system,
        workload=workload,
        run=0,
        ops=ops,
        seconds=round(seconds, 4),
        ops_per_sec=round(ops / seconds, 1) if seconds else float("inf"),
        p50_us=round(statistics.median(latencies), 1),
        p99_us=round(p99, 1),
    )


def run_workloads(
    sut: System, size: int, durable_ops: int, queries: int, seconds: float, seed: int
) -> list[Result]:
    rng = random.Random(seed)
    records = [make_record(i, rng) for i in range(size)]
    batches = [records[i : i + 1000] for i in range(0, size, 1000)]
    results = [
        measure(
            sut.name,
            "bulk insert (1000/txn)",
            [lambda b=b: sut.bulk_insert(b) for b in batches],
            1000,
        )
    ]
    extra = [make_record(size + i, rng) for i in range(durable_ops)]
    single = measure(
        sut.name, "single insert (durable)", [lambda r=r: sut.insert_one(r) for r in extra]
    )
    results.append(single)
    next_id = size + durable_ops
    for threads in CONCURRENT_THREADS:
        per_thread = max(1, durable_ops // threads)
        shares = [
            [make_record(next_id + n * per_thread + i, rng) for i in range(per_thread)]
            for n in range(threads)
        ]
        next_id += threads * per_thread
        workload = f"concurrent inserts (durable), {threads} threads"
        if (result := measure_threads(sut, workload, [inserts(share) for share in shares])) is None:
            break
        results.append(result)
    made = measure(sut.name, "two indexes for these records", [sut.create_indexes], next_id)
    if sut.name != "tinydb":  # it has none
        results.append(made)
    ids = [rng.randrange(size) for _ in range(queries)]
    results.append(measure(sut.name, "point read by _id", [lambda i=i: sut.get(i) for i in ids]))
    upd = [rng.randrange(size) for _ in range(durable_ops)]
    results.append(
        measure(sut.name, "update by _id (durable)", [lambda i=i: sut.increment(i) for i in upd])
    )
    # Those of the single inserts: the first ones must stay for what follows.
    gone = range(size, size + single.ops)
    results.append(
        measure(sut.name, "delete by _id (durable)", [lambda i=i: sut.delete(i) for i in gone])
    )
    for name in MIXES:
        if (result := measure_threads(sut, name, mix(name, size, seconds, seed))) is not None:
            results.append(result)
    few = max(10, queries // 20)
    cities = [rng.choice(CITIES) for _ in range(few)]
    results.append(
        measure(
            sut.name, "indexed equality (~1/8 rows)", [lambda c=c: sut.by_city(c) for c in cities]
        )
    )
    lows = [rng.randint(18, 90) for _ in range(queries // 4)]
    results.append(
        measure(
            sut.name,
            "indexed range, sorted, limit 50",
            [lambda x=x: sut.age_range(x) for x in lows],
        )
    )
    scans = [rng.random() * 1000 for _ in range(max(3, few // 4))]
    results.append(
        measure(sut.name, "full scan + filter", [lambda t=t: sut.scan_filter(t) for t in scans])
    )
    results.append(
        measure(sut.name, "sorted without an index, limit 20", [sut.top_scores] * max(3, few // 4))
    )
    results.append(
        measure(
            sut.name, "group by (aggregate)", [sut.group_by_city for _ in range(max(3, few // 4))]
        )
    )
    return results


# --- what else Senorita does --------------------------------------------------------------


def run_features(sut: SenoritaSystem, size: int, durable_ops: int, queries: int) -> list[Result]:
    """On the records that the other workloads have left."""
    rng = random.Random(size)
    db = sut.cluster["bench"]
    people = db["people"]
    few, some = max(3, queries // 100), max(10, queries // 4)
    ids = [rng.randrange(size) for _ in range(queries)]
    ages = [rng.randint(18, 90) for _ in range(some)]
    cities = [rng.choice(CITIES) for _ in range(some)]
    changes = [rng.randrange(size) for _ in range(durable_ops)]
    total = people.count()

    @people.update
    def birthday(person: Any) -> None:
        person.age += 1

    def transaction(first: int) -> None:
        def work(txn: senorita.Transaction) -> None:
            for rid in range(first, first + 100):
                txn["bench"]["people"].update_one({"_id": rid % size}, {"$inc": {"score": 1}})

        sut.cluster.run_transaction(work)

    def out_and_in() -> None:
        file = io.StringIO()
        people.export_ndjson(file)
        file.seek(0)
        db["copies"].import_ndjson(file)
        db.drop_collection("copies")

    work: dict[str, tuple[int, list[Callable[[], Any]]]] = {
        "two fields of every record": (
            total,
            [lambda: people.find({}, {"name": 1, "age": 1}).to_list()] * few,
        ),
        "distinct values": (total, [lambda: people.distinct("city")] * few),
        "sorted without an index, all of them": (
            total,
            [lambda: people.find(sort="score").to_list()] * few,
        ),
        "a regular expression": (
            total,
            [lambda: people.count({"name": senorita.trusted({"$regex": "9$"})})] * few,
        ),
        "count through an index": (
            1,
            [lambda c=c: people.count({"city": c}) for c in cities],
        ),
        "transaction of 100 updates": (100, [lambda i=i: transaction(i) for i in ids[:few]]),
        "update of many records": (
            total // len(CITIES),
            [lambda c=c: people.update_many({"city": c}, {"$inc": {"score": 1}}) for c in CITIES],
        ),
        "export and import of JSON": (total, [out_and_in] * 2),
        "get(key)": (1, [lambda i=i: people.get(i) for i in ids]),
        "get(condition)": (1, [lambda i=i: people.get(t"_id == {i}") for i in ids]),
        "a loop over 50 records": (
            1,
            [
                lambda a=a: [p.name for p in people.where(t"age >= {a}").sort("age").limit(50)]
                for a in ages
            ],
        ),
        "where(...).update(...)": (
            1,
            [lambda i=i: people.where(_id=i).update(t"age += 1") for i in changes],
        ),
        "a decorated function": (1, [lambda i=i: birthday(i) for i in changes]),
        "deletion of many records": (
            total // len(CITIES),
            [lambda c=c: people.delete_many({"city": c}) for c in CITIES],
        ),
    }
    return [
        measure(sut.name, f"features: {name}", calls, per_op)
        for name, (per_op, calls) in work.items()
    ]


# --- the asyncio API ----------------------------------------------------------------------


async def measure_async(
    system: str, workload: str, calls: list[Callable[[], Awaitable[Any]]]
) -> Result:
    """Await each call in turn, as one request handler would."""
    latencies: list[float] = []
    start = time.perf_counter()
    for call in calls:
        t0 = time.perf_counter_ns()
        await call()
        latencies.append((time.perf_counter_ns() - t0) / 1000)
    seconds = time.perf_counter() - start
    return _result(system, workload, latencies, seconds, len(calls))


async def measure_tasks(
    system: str,
    workload: str,
    coll: senorita.AsyncCollection,
    shares: list[list[dict[str, Any]]],
) -> Result:
    """Insert each share of records from its own task, all tasks at once."""
    latencies: list[list[float]] = [[] for _ in shares]
    start_line = asyncio.Event()

    async def work(n: int) -> None:
        await start_line.wait()
        for record in shares[n]:
            t0 = time.perf_counter_ns()
            await coll.insert_one(record)
            latencies[n].append((time.perf_counter_ns() - t0) / 1000)

    tasks = [asyncio.create_task(work(n)) for n in range(len(shares))]
    await asyncio.sleep(0)  # every task is waiting at the start line
    start = time.perf_counter()
    start_line.set()
    await asyncio.gather(*tasks)
    seconds = time.perf_counter() - start
    every = [x for share in latencies for x in share]
    return _result(system, workload, every, seconds, len(every))


async def run_async_workloads(
    name: str,
    opening: Callable[[], Any],
    size: int,
    durable_ops: int,
    queries: int,
    seed: int,
) -> list[Result]:
    """Writes and point reads through the asyncio API, on a fresh cluster
    loaded with the same records as the sync run."""
    rng = random.Random(seed)
    records = [make_record(i, rng) for i in range(size)]
    async with opening() as cluster:
        coll = cluster["bench"]["people"]
        for i in range(0, size, 1000):
            await coll.insert_many(records[i : i + 1000])
        extra = [make_record(size + i, rng) for i in range(durable_ops)]
        results = [
            await measure_async(
                name,
                "async: single insert (durable)",
                [functools.partial(coll.insert_one, r) for r in extra],
            )
        ]
        next_id = size + durable_ops
        for tasks in CONCURRENT_TASKS:
            per_task = max(1, durable_ops // tasks)
            shares = [
                [make_record(next_id + n * per_task + i, rng) for i in range(per_task)]
                for n in range(tasks)
            ]
            next_id += tasks * per_task
            workload = f"async: concurrent inserts (durable), {tasks} tasks"
            results.append(await measure_tasks(name, workload, coll, shares))
        # The same indexes as the sync run: updates of "age" maintain one.
        await coll.create_index("city")
        await coll.create_index("age")
        ids = [rng.randrange(size) for _ in range(queries)]
        results.append(
            await measure_async(
                name,
                "async: point read by _id",
                [functools.partial(coll.find_one, {"_id": i}) for i in ids],
            )
        )
        upd = [rng.randrange(size) for _ in range(durable_ops)]
        results.append(
            await measure_async(
                name,
                "async: update by _id (durable)",
                [functools.partial(coll.update_one, {"_id": i}, {"$inc": {"age": 1}}) for i in upd],
            )
        )
    return results


# --- what encryption costs ----------------------------------------------------------------


def run_uncached_workloads(
    name: str,
    path: Path,
    encryption: senorita.Encryption | str,
    size: int,
    queries: int,
    seed: int,
) -> list[Result]:
    """Reads that miss the cache, on a cluster that the other workloads filled
    (and, if it is encrypted, a change of its data key)."""
    rng = random.Random(seed)
    ids = [rng.randrange(size) for _ in range(queries)]
    with senorita.open_cluster(path, cache_size="1MiB", encryption=encryption) as cluster:
        coll = cluster["bench"]["people"]
        reads = [lambda i=i: coll.find_one({"_id": i}) for i in ids]
        counts = [coll.count for _ in range(max(3, queries // 100))]
        results = [
            measure(name, "uncached: point read by _id", reads),
            measure(name, "uncached: count every record", counts),
        ]
    if encryption != "none":
        with senorita.open_cluster(path, encryption=encryption) as cluster:
            pages = cluster._engine.stats()["page_count"]  # type: ignore[attr-defined]
            rotate = cluster.encryption.rotate_data_key
            results.append(measure(name, "change the data key (pages)", [rotate], pages))
    return results


Factories = dict[str, Callable[[str], System]]


def other_systems(args: argparse.Namespace, base: Path) -> tuple[Factories, dict[str, str]]:
    """Those that ``--others`` asks for, as far as they are there; and their versions."""
    systems: Factories = {}
    versions: dict[str, str] = {}
    if not args.others:
        return systems, versions
    if (lmdb := others.installed("lmdb")) is not None:
        systems["lmdb"] = lambda name: others.LmdbSystem(base / name)
        versions["lmdb"] = ".".join(map(str, lmdb.version()))
    if (tinydb := others.installed("tinydb")) is not None:
        systems["tinydb"] = lambda name: others.TinySystem(base / f"{name}.json")
        versions["tinydb"] = tinydb.__version__
    if (pymongo := others.installed("pymongo")) is not None and args.mongod is not None:
        versions["pymongo"] = pymongo.version

        def mongodb(name: str, *, journal: bool) -> System:
            # Only for its turn: a server writes to the disk also if nobody asks it.
            server = others.MongoServer(args.mongod, base / name)
            versions["mongodb"] = server.version
            return others.MongoSystem(name, server, journal=journal)

        systems["mongodb"] = functools.partial(mongodb, journal=True)
        systems["mongodb-relaxed"] = functools.partial(mongodb, journal=False)
    return systems, versions


def without_home(directory: Path) -> str:
    """A folder as the results can name it, which others read: not who ran this."""
    try:
        return str(Path("~", directory.resolve().relative_to(Path.home().resolve())))
    except ValueError:
        return str(directory)


def environment(directory: Path) -> dict[str, Any]:
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor() or "unknown",
        "cpu_count": os.cpu_count(),
        "python": sys.version.split()[0],
        "senorita": senorita.__version__,
        "sqlite": sqlite3.sqlite_version,
        "data_directory": without_home(directory),
        "date": time.strftime("%Y-%m-%d"),
    }


def main(argv: list[str] | None = None) -> Report:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--size", type=int, default=20_000, help="records loaded")
    parser.add_argument("--durable-ops", type=int, default=500, help="single durable writes")
    parser.add_argument("--queries", type=int, default=2_000, help="point reads")
    parser.add_argument("--seconds", type=float, default=2.0, help="of each mixed workload")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--repeat", type=int, default=1, help="runs, each on fresh data")
    parser.add_argument("--rest", type=float, default=0, help="idle seconds before each system")
    parser.add_argument("--quick", action="store_true", help="tiny sizes (smoke test)")
    parser.add_argument("--json", type=Path, help="write raw results here")
    parser.add_argument("--dir", type=Path, help="where to put data (default: a temp dir)")
    parser.add_argument("--others", action="store_true", help="LMDB, TinyDB and MongoDB, too")
    parser.add_argument("--mongod", type=Path, help="the server program of MongoDB")
    parser.add_argument(
        "--only", action="append", metavar="SYSTEM", help="may be repeated, or a pattern (sqlite*)"
    )
    args = parser.parse_args(argv)
    if args.quick:
        args.size, args.durable_ops, args.queries, args.seconds = 2_000, 20, 100, 0.2

    report = Report(
        environment=environment(args.dir or Path(tempfile.gettempdir())),
        settings={
            "size": args.size,
            "durable_ops": args.durable_ops,
            "queries": args.queries,
            "mixed": f"{MIXED_THREADS} threads, {args.seconds} s each, zipfian (0.99)",
            "seed": args.seed,
            "repeat": args.repeat,
            "rest": args.rest,
            "senorita_durability": "group: durable on return, syncs shared; relaxed: 100 ms",
            "sqlite_durability": "journal_mode=WAL, synchronous=FULL (sqlite) or NORMAL",
            "mongodb_durability": "one mongod, w=1, j=True (mongodb) or j=False (relaxed)",
            "lmdb_durability": "sync on every commit",
            "tinydb_durability": "none",
            "async": "senorita.open_async, one event loop, default max_concurrent_ops",
            "encryption": "AES-256-GCM if the CPU has instructions for it",
        },
    )
    os.environ.setdefault("SENORITA_MASTER_KEY", senorita.generate_key())
    key = senorita.Encryption("env")

    def wanted(name: str) -> bool:
        return not args.only or any(fnmatch(name, only) for only in args.only)

    for run in range(args.repeat):
        with tempfile.TemporaryDirectory(dir=args.dir) as tmp:
            base = Path(tmp)
            strangers, versions = other_systems(args, base)
            systems: dict[str, Callable[[str], System]] = {
                "senorita-btree": lambda name, base=base: SenoritaSystem(
                    name, senorita.open_cluster(base / name, create=True, encryption="none")
                ),
                "senorita-btree-encrypted": lambda name, base=base: SenoritaSystem(
                    name, senorita.open_cluster(base / name, create=True, encryption=key)
                ),
                "senorita-btree-relaxed": lambda name, base=base: SenoritaSystem(
                    name,
                    senorita.open_cluster(
                        base / name, create=True, durability="relaxed", encryption="none"
                    ),
                ),
                "senorita-memory": lambda name: SenoritaSystem(name, senorita.open_cluster()),
                "sqlite": lambda name, base=base: SqliteSystem(base / f"{name}.db"),
                "sqlite-normal": lambda name, base=base: SqliteSystem(
                    base / f"{name}.db", "NORMAL"
                ),
                **strangers,
            }
            # Another one is the first in each run: what a place in the order does to a
            # system, it does to all.
            names = [name for name in systems if wanted(name)]
            first = run % max(len(names), 1)
            for name in names[first:] + names[:first]:
                time.sleep(args.rest)
                sut = systems[name](name)
                try:
                    results = run_workloads(
                        sut, args.size, args.durable_ops, args.queries, args.seconds, args.seed
                    )
                    if name == "senorita-memory":
                        results += run_features(sut, args.size, args.durable_ops, args.queries)
                finally:
                    sut.close()
                if name in ("senorita-btree", "senorita-btree-encrypted"):
                    results += run_uncached_workloads(
                        name,
                        base / name,
                        key if name.endswith("encrypted") else "none",
                        args.size,
                        args.queries,
                        args.seed,
                    )
                if name == "senorita-btree":
                    with senorita.open_cluster(base / name, encryption="none") as cluster:
                        again = SenoritaSystem(name, cluster)
                        results += run_features(again, args.size, args.durable_ops, args.queries)
                for result in results:
                    result.run = run
                    report.results.append(result)
            open_async = functools.partial(senorita.open_async, create=True, encryption="none")
            asyncs: list[tuple[str, Callable[[], Any]]] = [
                ("senorita-btree", functools.partial(open_async, base / "async")),
                (
                    "senorita-btree-relaxed",
                    functools.partial(open_async, base / "relaxed-async", durability="relaxed"),
                ),
                ("senorita-memory", senorita.open_async),
            ]
            for name, opening in asyncs:
                if not wanted(name):
                    continue
                for result in asyncio.run(
                    run_async_workloads(
                        name, opening, args.size, args.durable_ops, args.queries, args.seed
                    )
                ):
                    result.run = run
                    report.results.append(result)
            report.environment.update(versions)

    print(format_table(report))
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps({**asdict(report)}, indent=2), encoding="utf-8")
    return report


def format_table(report: Report) -> str:
    """Median ops/s per workload; with several runs, also the min-max range."""
    systems = list(dict.fromkeys(r.system for r in report.results))
    workloads = list(dict.fromkeys(r.workload for r in report.results))
    runs: dict[tuple[str, str], list[Result]] = {}
    for r in report.results:
        runs.setdefault((r.system, r.workload), []).append(r)
    header = "| Workload | " + " | ".join(f"{s} ops/s (p50 µs)" for s in systems) + " |"
    lines = [header, "|---|" + "---|" * len(systems)]
    for w in workloads:
        cells = []
        for s in systems:
            rs = runs.get((s, w), [])
            if not rs:
                cells.append("-")
                continue
            ops = sorted(r.ops_per_sec for r in rs)
            p50 = statistics.median(r.p50_us for r in rs)
            spread = f" [{ops[0]:,.0f}-{ops[-1]:,.0f}]" if len(rs) > 1 else ""
            cells.append(f"{statistics.median(ops):,.0f}{spread} ({p50:,.0f})")
        lines.append(f"| {w} | " + " | ".join(cells) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    main()
