"""Reads and the GIL (``crates/senorita-python/src/gil.rs``; M7 design, step 8).

A small read keeps the GIL while it finds what it needs in the cache. It goes on
without it where it has to wait for the disk, so that other threads can run."""

from __future__ import annotations

import random
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from senorita import _core
from senorita._codec import decode_record, encode_record
from senorita._query import compile_query

WHOLE = _core.Decoder(frozenset(), False, "dict")
RECORDS, INDEX = 5, 6  # trees
COUNT = 4000
LONGEST = 0.02  # a read that takes so many seconds ends early


def key(i: int) -> bytes:
    return b"%06d" % i


def value(i: int) -> bytes:
    # Now and then one that does not fit on a page.
    return encode_record(
        {"_id": i, "n": i * 7919 % 11, "fill": "x" * (9000 if i % 97 == 0 else 700)}
    )


VALUES = {key(i): value(i) for i in range(COUNT)}
#: The index has the records in another order.
ENTRIES = {key(i * 7 % COUNT): key(i) for i in range(COUNT)}


@pytest.fixture(scope="module")
def engine(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_core.BTreeEngine]:
    """4 MB of records with a cache of 256 kB."""
    engine = _core.BTreeEngine(
        str(tmp_path_factory.mktemp("gil") / "cluster"),
        create=True,
        page_size=4096,
        cache_pages=64,
        wal_segment_size=1 << 20,
        checkpoint_wal_size=1 << 21,
        owner="test",
        durability="relaxed",
    )
    for tree, entries in ((RECORDS, VALUES), (INDEX, ENTRIES)):
        rows = list(entries.items())
        for start in range(0, COUNT, 25):
            engine.commit([(0, tree, k, v) for k, v in rows[start : start + 25]])
    yield engine
    engine.close()


def test_reads_that_leave_the_cache_on_their_way(engine: _core.BTreeEngine) -> None:
    """They go on where they stopped: nothing is missing, nothing comes twice."""
    rng = random.Random(1)
    _, ts = engine.snapshot()
    ordered = sorted(VALUES)
    matcher = _core.Matcher(compile_query({"n": 3})[1])
    matching = {k for k, v in VALUES.items() if matcher.matches(v)}
    assert 300 < len(matching) < 400
    for _ in range(300):
        lo, hi = (key(rng.randrange(COUNT)) if rng.random() < 0.8 else None for _ in range(2))
        reverse, index, docs = (rng.random() < 0.5 for _ in range(3))
        limit, max_bytes, looks = (
            rng.choice([1, 30, 256]),
            rng.choice([2000, 1 << 20]),
            rng.choice([40, 1024]),
        )
        inside = [k for k in ordered if (lo is None or k >= lo) and (hi is None or k < hi)]
        inside = inside[::-1] if reverse else inside
        records = [ENTRIES[k] if index else k for k in inside]
        tree, joined = (INDEX, RECORDS) if index else (RECORDS, None)
        seen, begins = 0, (hi if reverse else lo)
        for _ in range(rng.choice([3, 10_000])):  # not always up to the end
            bounds = (lo, begins) if reverse else (begins, hi)
            began = time.perf_counter()
            rows, picks, sure, examined, rest = engine.select(
                tree, *bounds, reverse, limit, max_bytes, looks, matcher, docs, joined, ts
            )
            slow = time.perf_counter() - began >= LONGEST
            part = records[seen : seen + examined]
            wanted = [i for i, k in enumerate(part) if k in matching]
            if docs:
                assert picks == wanted and sure == 0
                assert rows == [(part[i], VALUES[part[i]]) for i in wanted]
                decoded = engine.documents(
                    *(tree, *bounds, reverse, limit, max_bytes, looks, matcher, joined, ts),
                    WHOLE,
                )
                assert decoded is not None
                found, last, examined, rest = decoded
                part = records[seen : seen + examined]
                rows = [(k, VALUES[k]) for k in part if k in matching]
                assert found == [decode_record(raw) for _, raw in rows]
                assert last == (rows[-1] if rows else None)
            else:
                assert (rows, picks, sure) == ([], [], len(wanted))
            seen, begins = seen + examined, rest
            if rest is None:
                assert seen == len(inside)
                break
            assert examined or looks == 40 or slow
        some = rng.sample(ordered, 60)
        for _ in range(2):  # the second time, the first ones are in the cache
            began = time.perf_counter()
            values = engine.get_many(RECORDS, some, ts, max_bytes)
            slow = time.perf_counter() - began >= LONGEST
            assert values == [VALUES[k] for k in some[: len(values)]]
            sizes = [len(v) for v in values if v is not None]
            assert len(sizes) == 60 or sum(sizes) >= max_bytes or slow
            assert sum(sizes[:-1]) < max_bytes
        rows, rest = engine.chunk(RECORDS, lo, hi, reverse, limit, max_bytes, ts)
        assert rows == [(k, VALUES[k]) for k in inside[: len(rows)]]
        assert rest is not None or len(rows) == len(inside)
        rows = engine.scan(RECORDS, lo, hi, reverse, limit, ts)
        assert rows == [(k, VALUES[k]) for k in inside[:limit]]


Read = Callable[[_core.BTreeEngine, random.Random, int], Any]
READS: dict[str, Read] = {
    "get": lambda engine, rng, ts: engine.get(RECORDS, key(rng.randrange(COUNT)), ts),
    "get_many": lambda engine, rng, ts: engine.get_many(
        RECORDS, [key(rng.randrange(COUNT)) for _ in range(5)], ts
    ),
    "chunk": lambda engine, rng, ts: engine.chunk(
        RECORDS, key(rng.randrange(COUNT)), None, False, 20, 1 << 20, ts
    ),
    "select": lambda engine, rng, ts: engine.select(
        *(INDEX, None, key(rng.randrange(COUNT)), True, 20, 1 << 20, 1024),
        *(None, True, RECORDS, ts),
    ),
    "documents": lambda engine, rng, ts: engine.documents(
        *(INDEX, None, key(rng.randrange(COUNT)), True, 20, 1 << 20, 1024),
        *(None, RECORDS, ts, WHOLE),
    ),
    "scan": lambda engine, rng, ts: engine.scan(
        RECORDS, key(rng.randrange(COUNT)), None, False, 20, ts
    ),
}


@pytest.mark.parametrize("name", READS)
def test_other_threads_run_while_one_reads_from_the_disk(
    engine: _core.BTreeEngine, name: str
) -> None:
    """With this switch interval, a thread that needs the GIL gets it only when the
    one that has it gives it up."""
    _, ts = engine.snapshot()
    stop, many = False, 50_000

    def read() -> int:
        rng = random.Random(2)
        for done in range(many):
            if stop:
                return done
            READS[name](engine, rng, ts)
        return many

    interval = sys.getswitchinterval()
    with ThreadPoolExecutor(1) as pool:
        sys.setswitchinterval(3600)
        try:
            reading = pool.submit(read)
            for _ in range(10):
                time.sleep(0.001)  # gives it up, and needs it again
            stop = True
        finally:
            sys.setswitchinterval(interval)
        assert 0 < reading.result() < many


def test_reads_beside_a_thread_that_only_computes(engine: _core.BTreeEngine) -> None:
    """That one lets go of the GIL only when a switch interval is over. If each read
    from the disk cost so much time, this would take 10 seconds."""
    _, ts = engine.snapshot()
    stop = False

    def compute() -> None:
        while not stop:
            sum(range(100))

    thread = threading.Thread(target=compute)
    thread.start()
    rng, start = random.Random(3), time.perf_counter()
    for _ in range(2000):
        READS["get"](engine, rng, ts)
    took = time.perf_counter() - start
    stop = True
    thread.join()
    assert took < 5


def test_reads_at_once_do_not_wait_for_the_disk_either(engine: _core.BTreeEngine) -> None:
    """Who had to wait long for the GIL keeps it as long, even while it reads from the
    disk. But not in a read that never waits (``at_once()``)."""
    _, ts = engine.snapshot()
    quick = engine.at_once()
    stop = False

    def compute() -> None:
        while not stop:
            sum(range(100))

    thread = threading.Thread(target=compute)
    thread.start()
    rng, refused = random.Random(4), 0
    try:
        for _ in range(60):
            READS["get"](engine, rng, ts)  # now it may keep the GIL
            for _ in range(5):
                k = key(rng.randrange(COUNT))
                try:
                    assert quick.get(RECORDS, k, ts) == VALUES[k]
                except _core.NotAtOnce:
                    refused += 1
    finally:
        stop = True
        thread.join()
    assert refused > 240  # of 300, because a tenth of the pages is in the cache


CLOSED = """
import sys, threading
from senorita import _core, errors

path = sys.argv[1]
engine = _core.BTreeEngine(path, create=True, page_size=4096, cache_pages=64,
                           wal_segment_size=1 << 20, checkpoint_wal_size=1 << 21, owner="test")
engine.commit([(0, 1, b"key", b"value")])
engine.close()
salvage = _core.Salvage(path, "test")
assert salvage.trees() == [1]
salvage.close()

made = errors.SenoritaError.__init__
def make(self, *args, **kwargs):
    # Another thread runs, and closes them too.
    for close in (engine.close, salvage.close):
        thread = threading.Thread(target=close)
        thread.start()
        thread.join()
    made(self, *args, **kwargs)

errors.SenoritaError.__init__ = make
for call in (lambda: engine.get(1, b"key"), engine.stats, salvage.trees, salvage.found):
    try:
        call()
    except errors.InvalidOperation as exc:
        print(exc)
"""


def test_a_closed_engine_that_is_used_and_closed_again(tmp_path: Path) -> None:
    """The error is made by Python code, so other threads can run meanwhile. If a
    lock were held then, one that needs it would stop the whole process."""
    done = subprocess.run(
        [sys.executable, "-c", CLOSED, str(tmp_path / "c")],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.stdout.splitlines() == ["storage engine is closed"] * 4, done.stderr
