"""Limits: no single request may take the server's time or memory for itself
(plan 8.10; M4 design 5.1)."""

from __future__ import annotations

import inspect
import io
import math
import random
import subprocess
import sys
import textwrap
import time
import tracemalloc
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import F, ResourceLimitExceeded, ValidationError, trusted
from senorita._core import Matcher
from senorita._query import (
    compile_filter,
    compile_query,
    compile_sort,
    compile_update,
    normalize_sort,
)
from senorita._query.limits import size_of
from senorita._query.paths import resolve
from senorita._query.update import Updater
from senorita.storage import CHUNK_BYTES, Snapshot, btree

from ._clusters import unhurried
from .conftest import DISK_CONFIG
from .test_engine import selected

Call = Callable[[senorita.Collection, Any], Any]

#: Every method with a time limit: each looks for records with ``n >= 0``.
TIMED: dict[str, Call] = {
    "find": lambda c, t: c.find(F.n >= 0, timeout=t).to_list(),
    "find_one": lambda c, t: c.find_one(F.n >= 0, timeout=t),
    "count": lambda c, t: c.count(F.n >= 0, timeout=t),
    "distinct": lambda c, t: c.distinct("n", timeout=t),
    "aggregate": lambda c, t: c.aggregate([{"$match": F.n >= 0}], timeout=t).to_list(),
    "update_one": lambda c, t: c.update_one(F.n >= 0, {"$set": {"x": 1}}, timeout=t),
    "update_many": lambda c, t: c.update_many(F.n >= 0, {"$set": {"x": 1}}, timeout=t),
    "replace_one": lambda c, t: c.replace_one(F.n >= 0, {"x": 1}, timeout=t),
    "find_one_and_replace": lambda c, t: c.find_one_and_replace(F.n >= 0, {"x": 1}, timeout=t),
    "find_one_and_update": lambda c, t: c.find_one_and_update(
        F.n >= 0, {"$set": {"x": 1}}, timeout=t
    ),
    "find_one_and_delete": lambda c, t: c.find_one_and_delete(F.n >= 0, timeout=t),
    "delete_one": lambda c, t: c.delete_one(F.n >= 0, timeout=t),
    "delete_many": lambda c, t: c.delete_many(F.n >= 0, timeout=t),
}
NO_TIME = 1e-9  # over before the first record


@pytest.fixture
def numbers(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_many([{"_id": i, "n": i, "g": i % 3, "tags": ["a", "b"]} for i in range(300)])
    return coll


# --- time -----------------------------------------------------------------------------


@pytest.mark.parametrize("cls", [senorita.Collection, senorita.AsyncCollection])
def test_every_method_that_looks_for_records_has_a_time_limit(cls: type) -> None:
    """A method added later must take ``timeout`` and join this suite."""
    looking = {
        name
        for name, method in inspect.getmembers(cls, inspect.isfunction)
        if not name.startswith("_")
        and {"filter", "pipeline"} & inspect.signature(method).parameters.keys()
    }
    assert looking - {"export_ndjson"} == set(TIMED)
    for name in TIMED:
        assert "timeout" in inspect.signature(getattr(cls, name)).parameters, name


@pytest.mark.parametrize("method", TIMED)
def test_out_of_time(numbers: senorita.Collection, method: str) -> None:
    before = numbers.find({}, sort="_id").to_list()
    with pytest.raises(ResourceLimitExceeded, match="time limit"):
        TIMED[method](numbers, NO_TIME)
    assert numbers.find({}, sort="_id").to_list() == before  # a write wrote nothing
    for enough in ("1m", 60, math.inf, "inf", None):
        TIMED[method](numbers, enough)


def test_out_of_time_for_one_record(numbers: senorita.Collection) -> None:
    """A write to a record that its key names has a shorter way, with the same limit."""
    for write in (
        lambda: numbers.update_one({"_id": 1}, {"$set": {"n": 0}}, timeout=NO_TIME),
        lambda: numbers.replace_one({"_id": 1}, {}, timeout=NO_TIME),
        lambda: numbers.find_one_and_update({"_id": 1}, {"$set": {"n": 0}}, timeout=NO_TIME),
        lambda: numbers.delete_one({"_id": 1}, timeout=NO_TIME),
    ):
        with pytest.raises(ResourceLimitExceeded, match="time limit"):
            write()
    assert numbers.get(1) == {"_id": 1, "n": 1, "g": 1, "tags": ["a", "b"]}


@pytest.mark.parametrize("bad", [0, -1, "soon", True, math.nan])
def test_invalid_timeouts(numbers: senorita.Collection, bad: Any) -> None:
    with pytest.raises(ValidationError, match="timeout"):
        numbers.find({}, timeout=bad)


def test_the_default_time_limit_comes_from_the_configuration(tmp_path: Path) -> None:
    with senorita.open_cluster(query_timeout=NO_TIME) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": i} for i in range(10)])  # an insert has no limit
        for call in (lambda: coll.find().to_list(), lambda: coll.find().explain()):
            with pytest.raises(ResourceLimitExceeded, match="query_timeout"):
                call()
        assert coll.count(F._id >= 0, timeout=60) == 10
        assert coll.export_ndjson(io.StringIO()) == 10  # nor have jobs
        coll.create_index("a")
        assert coll.stats()["records"] == 10
    assert senorita.Config().query_timeout == 30
    toml = tmp_path / "senorita.toml"
    toml.write_text('[limits]\nquery_timeout = inf\nsort_memory_limit = "1MiB"\n', "utf-8")
    config = senorita.Config.load(toml, env={"SENORITA_LIMITS__MAX_IN_VALUES": "5"})
    assert (config.query_timeout, config.sort_memory_limit) == (math.inf, 2**20)
    assert (config.max_in_values, config.max_regex_length) == (5, 4096)


def test_the_readers_time_does_not_count(numbers: senorita.Collection) -> None:
    for cursor in (
        numbers.find({}, timeout=0.5),
        numbers.aggregate([{"$unwind": "$tags"}], timeout=0.5),
    ):
        seen = 0
        for _ in cursor:
            if seen in (0, 1, 100):
                time.sleep(0.3)  # 0.9 s in all
            seen += 1
        assert seen in (300, 600)


@pytest.mark.parametrize(
    "stage",
    [{"$group": {"_id": "$_id"}}, {"$sort": {"x": 1}}, {"$unwind": "$many"}],
    ids=["group", "sort", "unwind"],
)
def test_time_is_checked_after_the_last_record_was_read(
    numbers: senorita.Collection, stage: dict[str, Any]
) -> None:
    """These have read everything before the next stage starts, or make many of one."""
    if "$unwind" in stage:
        numbers.delete_many(F._id > 0)
        numbers.update_many({}, {"$set": {"many": list(range(400))}})
    # The first stage keeps what follows from becoming a part of the find().
    pipeline = [{"$addFields": {"x": 1}}, stage, {"$match": {"a": 1}}]
    cursor = numbers.aggregate(pipeline, timeout=60)
    budget = getattr(cursor, "_sync", cursor)._budget
    real = budget.start

    class Late:
        """Its time is up once the group's 300 records were read."""

        timeout, memory, began, stats = 60, 2**30, 0.0, None
        looks = 0

        def start(self) -> None:
            real()
            self.began = budget.began

        @property
        def deadline(self) -> float:
            self.looks += 1
            return math.inf if self.looks <= 300 else 0.0

        def check(self) -> None:
            """For the planner, which has nothing to choose here."""

        def out_of_time(self) -> Exception:
            return budget.out_of_time()  # type: ignore[no-any-return]

    late = Late()
    sync = getattr(cursor, "_target", cursor)
    sync._budget = sync._find._budget = late
    with pytest.raises(ResourceLimitExceeded, match="time limit"):
        sync.to_list()


def test_a_long_count_can_be_stopped(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(btree, "COUNT_SLICE", 10)
    monkeypatch.setattr(btree, "AT_ONCE_ENTRIES", 10)
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i} for i in range(95)])
    assert coll.count() == 95
    if cluster._engine.name == "btree":  # memory keeps the number at hand
        with pytest.raises(ResourceLimitExceeded, match="time limit"):
            coll.count(timeout=NO_TIME)


# --- memory ---------------------------------------------------------------------------


@pytest.fixture(params=["memory", "btree"])
def small(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[senorita.Collection]:
    """300 records of about 100 bytes, where a sort may hold 10 KiB."""
    if request.param == "memory":
        cluster = senorita.open_cluster(sort_memory_limit="10KiB")
    else:
        config = DISK_CONFIG.with_overrides(sort_memory_limit="10KiB")
        cluster = senorita.open_cluster(tmp_path / "c", create=True, config=config)
    with cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": i, "g": i % 2, "n": -i, "pad": f"{i:080}"} for i in range(300)])
        coll.create_index("g")
        yield coll


def test_what_must_be_held_is_limited(small: senorita.Collection) -> None:
    def pipeline(*stages: dict[str, Any]) -> Callable[[], Any]:
        return lambda: small.aggregate(list(stages)).to_list()

    everything: dict[str, Any] = {"$match": {}}
    more = small.create_index([("g", 1), ("n", 1)])  # does not have equal ones in key order
    for what, call in {
        "sorting": lambda: small.find({}, sort="n").to_list(),
        "sorting, again": lambda: small.find({}, sort=-F.g, hint=more).to_list(),  # 150 are equal
        "distinct": lambda: small.distinct("pad"),
        "$sort": pipeline(everything, {"$unset": "x"}, {"$sort": {"n": 1}}),
        "$group": pipeline({"$group": {"_id": None, "all": {"$push": "$$ROOT"}}}),
        "$group, again": pipeline({"$group": {"_id": None, "all": {"$addToSet": "$pad"}}}),
        "$group: first": pipeline({"$group": {"_id": "$_id", "one": {"$first": "$pad"}}}),
        "$group: keys": pipeline({"$group": {"_id": "$pad"}}),
        "$lookup": pipeline(
            {"$limit": 1},
            {"$lookup": {"from": "c", "localField": "g", "foreignField": "g", "as": "x"}},
        ),
    }.items():
        with pytest.raises(ResourceLimitExceeded, match="sort_memory_limit") as caught:
            call()
        assert what.split(",")[0].split(":")[0] in str(caught.value)


def test_what_need_not_be_held_is_not_limited(small: senorita.Collection) -> None:
    def ids(**find: Any) -> list[int]:
        return [d["_id"] for d in small.find({}, **find)]

    assert ids() == list(range(300))
    assert ids(sort="n", limit=5) == [299, 298, 297, 296, 295]  # only five are held
    assert ids(sort="n", skip=3, limit=2) == [296, 295]
    assert ids(sort="_id") == list(range(300))  # the order it is stored in
    assert ids(sort="g") == [*range(0, 300, 2), *range(1, 300, 2)]  # an index has this order
    assert ids(sort=-F.g, limit=3) == [1, 3, 5]  # the first of 150 equal keys, read backwards
    assert ids(sort=-F.g, skip=70, limit=2) == [141, 143]
    assert ids(sort=-F.g, skip=148, limit=4) == [297, 299, 0, 2]  # it does not hold the 150
    assert ids(sort=-F.g) == [*range(1, 300, 2), *range(0, 300, 2)]
    assert small.distinct("g") == [0, 1]
    last = small.aggregate([{"$group": {"_id": "$g", "last": {"$last": "$pad"}}}]).to_list()
    assert {g["_id"]: int(g["last"]) for g in last} == {0: 298, 1: 299}  # replaced, not added


def test_big_records_are_read_a_few_at_a_time(tmp_path: Path) -> None:
    blob = b"x" * 2**20
    with senorita.open_cluster(
        tmp_path / "c", create=True, cache_size="64MiB", encryption="none"
    ) as cluster:
        coll = cluster["db"]["c"]
        for i in range(12):
            coll.insert_one({"_id": i, "g": 1, "blob": blob})
        coll.create_index("g")
        with cluster._snapshot() as view:
            tree = coll._tree(view)
            assert tree is not None

            def check() -> None:
                largest, resume = 0, None
                keys: list[bytes] = []
                while True:
                    rows, resume = view.chunk(tree, resume, limit=4096)
                    largest = max(largest, len(rows))
                    keys += [pk for pk, _ in rows]
                    if resume is None:
                        break
                assert (largest, len(keys)) == (CHUNK_BYTES // 2**20, 12)
                assert len(view.get_many(tree, keys)) == largest

            unhurried(check)
        for filter in ({}, {"g": 1}, F._id.in_(list(range(12)))):
            assert [d["_id"] for d in coll.find(filter)] == list(range(12))


@pytest.mark.parametrize("spec", [{"g": 1}, {"t": trusted({"$in": [1, 2]})}, {"pad": "x"}, {}])
def test_big_records_do_not_fill_the_memory(tmp_path: Path, spec: dict[str, Any]) -> None:
    """However they are found: 40 MiB of them, of which only a few are in memory."""
    config = DISK_CONFIG.with_overrides(cache_size="64MiB")
    with senorita.open_cluster(tmp_path / "c", create=True, config=config) as cluster:
        coll = cluster["db"]["c"]
        blob = b"x" * 2**20
        for i in range(40):
            coll.insert_one({"_id": i, "g": 1, "t": [1, 2, i], "pad": "x", "blob": blob})
        coll.create_index("g")
        coll.create_index("t")
        tracemalloc.start()
        try:
            assert [d["_id"] for d in coll.find(spec, ["_id"])] == list(range(40))
            assert coll.count(spec) == 40
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert peak < 3 * CHUNK_BYTES


def test_threads_keep_no_memory_of_long_lists(tmp_path: Path) -> None:
    """The room for what a read finds is shared (``buffers.rs``). When each thread had its
    own, it kept 14 MiB after its first long list, for as long as it lived."""
    program = """
        import sys, threading
        import senorita
        from soak import memory

        with senorita.open_cluster(sys.argv[1], create=True, encryption="none") as cluster:
            coll = cluster["db"]["c"]
            coll.insert_many([{"_id": i, "text": "x" * 900} for i in range(1000)])
            coll.find().to_list()
            done, end = threading.Semaphore(0), threading.Event()

            def read():
                coll.find().to_list()
                done.release()
                end.wait()

            before = memory()
            for _ in range(8):
                threading.Thread(target=read).start()
                done.acquire()
            print((memory() - before) / 8 / 2**20)
            end.set()
    """
    run = [sys.executable, "-c", textwrap.dedent(program), str(tmp_path / "c")]
    done = subprocess.run(run, capture_output=True, text=True, cwd=Path(__file__).parent)
    assert done.returncode == 0, done.stderr
    assert float(done.stdout) < 5


def test_chunks_join_up_to_the_whole_scan(cluster: senorita.Cluster) -> None:
    """On every kind of view: both engines, and a transaction's own writes on top."""
    rng = random.Random(5)
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i, "k": i * 7 % 10} for i in range(0, 400, 2)])
    coll.create_index("k")
    matcher = Matcher(compile_query({"k": trusted({"$in": [1, 4, 7]})}, senorita.Config())[1])

    def check(view: Snapshot) -> None:
        layout = coll._layout(view)
        assert layout is not None
        tree, index = layout.tree, layout.specs[0].tree
        records = dict(whole := list(view.scan(tree)))
        for reverse in (False, True):
            for _ in range(6):
                lo, hi = (None, None) if rng.random() < 0.3 else sorted(rng.sample(whole, 2))
                bounds = [None if b is None else b[0] for b in (lo, hi)]
                rows, limit = [], rng.randint(1, 90)
                at = list(bounds)
                while True:
                    part, resume = view.chunk(tree, *at, reverse=reverse, limit=limit)
                    rows += part
                    if resume is None:
                        break
                    at[1 if reverse else 0] = resume
                assert rows == list(view.scan(tree, *bounds, reverse=reverse))
            for source in (tree, index):
                read = [
                    (pk, records[pk]) if source == index else (key, pk)
                    for key, pk in view.scan(source, reverse=reverse)
                ]
                want = [(pk, raw) for pk, raw in read if matcher.matches(raw)]
                assert 0 < len(want) < len(read)
                for docs in (False, True):
                    rows, picks, sure, examined = selected(
                        view,
                        source,
                        limit=rng.randint(1, 90),
                        looks=rng.choice([16, 1024]),
                        reverse=reverse,
                        matcher=matcher,
                        docs=docs,
                        records=None if source == tree else tree,
                    )
                    assert (sure, examined) == (0 if docs else len(want), len(read))
                    assert rows == (want if docs else [])
                    assert picks == ([read.index(row) for row in want] if docs else [])
        assert view.count(tree) == len(whole)

    with cluster._snapshot() as view:
        check(view)
    txn = cluster.transaction()
    mine = txn["db"]["c"]
    mine.delete_many((F._id > 100) & (F._id < 260))  # whole chunks of nothing
    mine.insert_many([{"_id": i, "k": i % 10} for i in range(1, 400, 4)])
    with getattr(txn, "_target", txn)._read() as view:
        check(view)
    txn.rollback()


def test_big_writes_stop_before_they_fill_the_memory(tmp_path: Path) -> None:
    config = DISK_CONFIG.with_overrides(cache_size="1MiB")
    with senorita.open_cluster(tmp_path / "c", create=True, config=config) as cluster:
        coll = cluster["db"]["c"]
        for start in range(0, 600, 50):
            rows = [{"_id": i, "pad": "x" * 5_000} for i in range(start, start + 50)]
            coll.insert_many(rows)
        seen = 0
        real = compile_update({"$set": {"y": 1}})

        def watch(doc: dict[str, Any], insert: bool) -> None:
            nonlocal seen
            seen += 1
            real(doc, insert)

        with pytest.MonkeyPatch.context() as patch:
            watched = Updater([watch], real.fields)
            patch.setattr("senorita._client.collection.compile_update", lambda *_: watched)
            with pytest.raises(ResourceLimitExceeded, match="cache_size"):
                coll.update_many({}, {"$set": {"y": 1}})
        assert 300 < seen < 500  # twice the cache: 2 MiB of the 3 MiB
        assert coll.count({"y": 1}) == 0
        txn = cluster.transaction()
        mine, big = txn["db"]["c"], {"$set": {"pad": "y" * 900_000}}
        with pytest.raises(senorita.TransactionTooLarge, match="max_write_set"):
            mine.update_many({}, big)
        assert mine.count(F.pad.matches("^y")) == 0  # all of it, or none
        txn.rollback()


async def test_async_batches_of_big_records_end_early() -> None:
    async with senorita.open_async() as cluster:
        coll = cluster["db"]["c"]
        for i in range(10):
            await coll.insert_one({"_id": i, "blob": b"x" * 2**20})
        for cursor in (coll.find(sort="_id"), coll.aggregate([{"$sort": {"_id": 1}}])):
            first = await anext(cursor)
            assert first["_id"] == 0
            assert len(cursor._buffer) < CHUNK_BYTES // 2**20 + 1
            assert [d["_id"] async for d in cursor] == list(range(1, 10))


# --- sizes and positions --------------------------------------------------------------


def test_lengths_are_configurable() -> None:
    with senorita.open_cluster(max_in_values=3, max_regex_length=5) as cluster:
        coll = cluster["db"]["c"]
        for op in ("$in", "$nin", "$all"):
            coll.find({"a": trusted({op: [1, 2, 3]})})
            with pytest.raises(ResourceLimitExceeded, match="max_in_values"):
                coll.find({"a": trusted({op: [1, 2, 3, 4]})})
        coll.find(F.a.matches("a" * 5))
        with pytest.raises(ResourceLimitExceeded, match="max_regex_length"):
            coll.find(F.a.matches("a" * 6))
    for name in ("max_in_values", "max_regex_length", "sort_memory_limit"):
        with pytest.raises(senorita.ConfigurationError, match=name):
            senorita.Config(**{name: 0})
    with pytest.raises(senorita.ConfigurationError, match="sync_interval"):
        senorita.Config(sync_interval=math.inf)


def test_many_ways_to_a_value() -> None:
    """In a list, a number in a path is a position and may be the name of a field, too.
    With lists in lists, the number of ways would double at each level."""
    doc: Any = {"0": 5}
    for _ in range(49):
        doc = {"0": [doc]}
    for length in (20, 50, 60, 75, 99):
        parts = ("0",) * length
        assert len(resolve(doc, parts)) < 99
        path = ".".join(parts)
        assert not compile_filter({path: 6})(doc)
        compile_sort(normalize_sort(path))(doc)
    assert resolve(doc, ("0",) * 99) == [5]  # by the positions
    assert 5 in resolve({"0": [{"0": [{"0": 5}]}]}, ("0",) * 3)  # by the names
    with senorita.open_cluster() as cluster:
        coll = cluster["db"]["items"]
        coll.create_index(".".join("0" * 70), name="deep")
        coll.insert_one(doc)
        assert coll.count(F[".".join("0" * 99)] == 5) == 1


def test_an_update_of_many_fields() -> None:
    """Whether two paths are in conflict was asked of each pair of them."""
    fields = {f"f{n}.a": n for n in range(50_000)}
    began = time.perf_counter()
    compile_update({"$set": fields})
    assert time.perf_counter() - began < 20  # it took minutes


def test_an_update_cannot_grow_an_array_without_end() -> None:
    def update(path: str) -> Any:
        doc = {"a": [0, 1]}
        compile_update({"$set": {path: 9}})(doc, False)
        return doc["a"]

    assert len(update("a.1002")) == 1003  # 1,000 empty positions, then the value
    for path in ("a.1003", "a.999999999", "a.1003.b"):
        with pytest.raises(ResourceLimitExceeded, match="past the end"):
            update(path)


@pytest.mark.parametrize("part", ["²", "٣", "1" * 5_000, "-1", "1_0", " 1"])
def test_only_small_plain_numbers_are_array_positions(part: str) -> None:
    doc = {"a": [5, 6, 7, 8]}
    assert not compile_filter({f"a.{part}": 8})(doc)
    with pytest.raises(ValidationError, match=r"is a list, and .* is no position in it"):
        compile_update({"$set": {f"a.{part}": 1}})(doc, False)
    compile_update({"$unset": {f"a.{part}": 1}})(doc, False)
    assert doc == {"a": [5, 6, 7, 8]}


# --- the same answers as before -------------------------------------------------------


def test_changing_a_filter_dict_after_find_changes_nothing(numbers: senorita.Collection) -> None:
    numbers.create_index("g")
    wanted: dict[str, Any] = {}
    cursors = []
    for g in range(3):
        wanted["g"] = g
        cursors.append(numbers.find(wanted))
    assert [{d["g"] for d in c} for c in cursors] == [{0}, {1}, {2}]


def test_all_matches_the_one_by_one_definition() -> None:
    rng = random.Random(1)
    values: list[Any] = [None, 1, 1.0, "a", [1], {"k": 1}]
    for _ in range(2_000):
        wanted = [rng.choice(values) for _ in range(rng.randint(1, 3))]
        doc: dict[str, Any] = {}
        if rng.random() < 0.9:
            many = [rng.choice(values) for _ in range(rng.randint(0, 4))]
            doc["f"] = rng.choice([many, rng.choice(values)])
        each = all(compile_filter({"f": senorita.literal(v)})(doc) for v in wanted)
        assert compile_filter({"f": trusted({"$all": wanted})})(doc) == each, (wanted, doc)


def test_unwind_keeps_everything_else(numbers: senorita.Collection) -> None:
    out = numbers.aggregate([{"$match": F._id < 2}, {"$unwind": "$tags"}, {"$set": {"x.0": 1}}])
    assert out.to_list() == [
        {"_id": i, "n": i, "g": i, "tags": t, "x": {"0": 1}} for i in (0, 1) for t in ("a", "b")
    ]


def test_size_of_is_close_to_the_stored_size() -> None:
    from senorita._codec import encode_record

    doc = {"_id": 1, "s": "x" * 50, "l": [1, 2.5, None, "ab"], "d": {"k": b"123", "e": {}}}
    assert 0.6 < size_of(doc) / len(encode_record(doc)) < 1.6
