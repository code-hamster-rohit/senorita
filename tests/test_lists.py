"""Lists of records that the engine decodes (``_planner.whole_lists``; M7 design,
step 10), against the records one after the other (``_planner.execute``)."""

from __future__ import annotations

import datetime as dt
import random
from collections.abc import Callable, Iterable, Iterator
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import F, InvalidOperation, ValidationError, trusted
from senorita._client import _planner
from senorita._client import cursor as cursors
from senorita._client.cursor import Cursor
from senorita.errors import CorruptionError, ResourceLimitExceeded, TransactionExpired

from ._clusters import damage_record, unhurried

pytestmark = pytest.mark.sync_only
NOW = dt.datetime.now(dt.UTC)


def records(rng: random.Random, count: int) -> list[dict[str, Any]]:
    return [
        {
            "_id": n,
            "a": rng.choice([0, 1, 1, 2, 2.5, "x", None, Decimal(3), 10**30, 10**60]),
            "b": {"c": rng.randrange(8), "d": "text" * rng.randrange(3)},
            "l": [rng.randrange(4) for _ in range(rng.randrange(3))],
            "m": [{"x": 1}] if rng.random() < 0.01 else {"x": rng.randrange(3)},
            "n": rng.randrange(1000),
            "t": rng.choice([NOW, NOW - dt.timedelta(days=1)]),
        }
        for n in range(count)
    ]


FILTERS: list[Any] = [
    None,
    {"a": 1},
    {"a": "nothing"},
    {"b.c": 3},
    F.n >= 700,
    (F.n >= 100) & (F.a == 2),
    {"a": trusted({"$in": [0, 1, "x"]})},
    {"l": 2},
    {"l": trusted({"$in": [1, 2]})},
    {"l": trusted({"$elemMatch": trusted({"$gt": 2})})},  # Python decides
    {"a": trusted({"$in": [0, 1, "x"]}), "l": trusted({"$elemMatch": trusted({"$gt": 2})})},
    {"m.x": 1},  # Python decides on a few
    {"a": trusted({"$in": [1, 2]}), "m.x": 1},
    {"_id": trusted({"$gt": 40, "$lte": 1500})},
    {"_id": trusted({"$in": [3, 5, 2000]})},
    {"a": 1, "l": trusted({"$size": 1})},
]
PROJECTIONS: list[Any] = [
    None,
    None,
    ["n"],
    {"a": False, "b": False},
    {"b.c": True},
    {"_id": False},
]
SORTS: list[Any] = [None, None, None, "_id", ("_id", -1), "n", ("n", -1), "b.c"]
SORTS += [[("a", 1), ("n", -1)], [("a", -1), ("n", 1)], [("a", 1), ("_id", -1)]]
INDEXES: list[Any] = ["a", "n", [("a", 1), ("n", -1)], "b.c", "l"]


def work_for(cursor: Cursor) -> tuple[Any, ...]:
    """What a query had to look at. Its plan counts as used once."""
    stats = cursor._budget.stats
    if stats is None:
        return ()
    [(_, plan)] = cursor._query._plans.values()
    seen = max(stats.keys_examined, stats.records_examined)
    assert (plan.runs, plan.seen) == (1, seen)
    return stats.plan, stats.keys_examined, stats.records_examined, stats.returned


def same_work(work: Iterable[tuple[Any, ...]]) -> None:
    """For queries with a limit of which Python has to look at some records, it is not
    the same if one of the reads has taken long."""
    first, *others = work
    assert all(other == first for other in others), (first, others)


def test_several_entries_for_one_record(cluster: senorita.Cluster) -> None:
    """An index has one for each item of a list. The record comes once."""
    coll = cluster["db"]["c"]
    coll.create_index("l")
    coll.insert_many({"_id": n, "l": [n, n + 1, n + 2]} for n in range(500))
    for condition, wanted in (
        ({"$in": [100, 101]}, [98, 99, 100, 101]),
        ({"$gte": 497}, [495, 496, 497, 498, 499]),
        ({"$lt": 2}, [0, 1]),
    ):
        found = coll.find({"l": trusted(condition)})
        assert found.explain().plan == "IXSCAN"
        assert sorted(record["_id"] for record in found.to_list()) == wanted


def test_what_the_transaction_itself_has_changed(cluster: senorita.Cluster) -> None:
    """Also if that is no change to the index."""
    coll = cluster["db"]["c"]
    coll.create_index("a")
    coll.insert_many({"_id": n, "a": n % 50, "n": 0} for n in range(500))
    with cluster.transaction() as txn:
        mine = txn["db"]["c"]
        mine.update_one({"_id": 107}, {"$set": {"n": 1}})
        found = mine.find({"a": 7})
        assert found.explain().plan == "IXSCAN"
        assert sum(record["n"] for record in found.to_list()) == 1
        assert sum(record["n"] for record in coll.find({"a": 7}).to_list()) == 0


def test_the_first_lists_are_short(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    """So the first record comes as soon as it is found, and who stops early has not
    waited for many more."""
    # Shorter ones than usual: a slow computer finds as many at a time, too.
    assert _planner._LIST == cursors._MOST == 1024
    monkeypatch.setattr(_planner, "_LIST", 100)
    monkeypatch.setattr(cursors, "_MOST", 100)
    coll = cluster["db"]["c"]
    coll.insert_many({"_id": n, "even": n % 2 == 0} for n in range(400))

    def expect(sizes: list[int], ask: Callable[[], Cursor], first: int = 4) -> None:
        def check() -> None:
            assert [len(some) for some in ask()._in_lists(first)] == sizes

        unhurried(check)

    expect([4, 16, 64, 100, 100, 100, 16], coll.find)
    expect([4, 16, 10], lambda: coll.find(limit=30))
    if cluster._engine.name == "btree":  # the other one looks at fewer records at a time
        expect([64, 36], lambda: coll.find({"even": True}, limit=100), 64)
    expect([150, 150, 100], lambda: coll.find().batch_size(150))
    expect([], lambda: coll.find({"_id": -1}))
    expect([4, 16, 64, 16], lambda: coll.find(sort="even", limit=100))  # it had to be sorted
    expect([40, 40, 20], lambda: coll.find(sort="even", limit=100).batch_size(40))
    # One after the other, because Python has to make what is wanted of each.
    expect([1, 2, 4, 8, 16, 32, 37], lambda: coll.find({}, {"a.b": True}, limit=100))

    def read(cursor: Cursor) -> int:
        assert cursor._budget.stats is not None
        return cursor._budget.stats.returned

    def some() -> None:
        cursor = coll.find()
        next(cursor)
        assert read(cursor) == 4
        assert cursor.to_list(5) == [{"_id": n, "even": n % 2 == 0} for n in range(1, 6)]
        assert read(cursor) == 20

    unhurried(some)
    for wanted, more in ((1, 1), (30, 30), (100, 100), (150, 200)):

        def as_many(wanted: int = wanted, more: int = more) -> None:
            cursor = coll.find()
            assert len(cursor.to_list(wanted)) == wanted
            assert read(cursor) == more
            assert len(cursor.to_list()) == 400 - wanted

        unhurried(as_many)


def test_a_record_that_python_decides_on(cluster: senorita.Cluster) -> None:
    """From there on, they come one after the other."""
    coll = cluster["db"]["c"]
    for_python = (131, 132, 133, 301)  # the matcher does not look into lists
    coll.insert_many(
        {"_id": n, "v": [{"x": n % 2}] if n in for_python else {"x": n % 2}, "w": n % 3}
        for n in range(500)
    )
    coll.create_index("w")
    limits = (0, 1, 2, 64, 65, 66, 67, 100)
    asks = [lambda c: list(c._resume()), lambda c: c.to_list(), list]
    for spec in ({"v.x": 1}, {"v.x": 1, "w": trusted({"$in": [0, 2]})}):
        for skip in (0, 1, 40, 64, 65, 66, 200):
            for limit in limits:

                def find(ask: Any, spec: Any = spec, skip: int = skip, limit: int = limit) -> Any:
                    cluster._plans.clear()
                    cursor = coll.find(spec, skip=skip, limit=limit)
                    docs = ask(cursor)
                    assert cursor._last is not None or not docs
                    return (docs, cursor._last and cursor._last[0]), work_for(cursor)

                found, work = zip(*map(find, asks), strict=True)
                assert found[0] == found[1] == found[2], (spec, skip, limit)
                if not work[0] == work[1] == work[2]:
                    unhurried(lambda find=find: same_work(find(ask)[1] for ask in asks))


def test_a_damaged_record_comes_after_the_others(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many({"_id": n} for n in range(100))
    damage_record(coll, 50)
    for ask in (lambda c: c.to_list(), lambda c: c.to_list(80), list):
        with pytest.raises(CorruptionError):
            ask(coll.find())
    cursor = coll.find()
    assert [next(cursor)["_id"] for _ in range(50)] == list(range(50))
    with pytest.raises(CorruptionError):
        next(cursor)
    assert cursor.to_list() == []
    with pytest.raises(CorruptionError):
        coll.find(skip=60).to_list()


def test_what_ends_a_cursor_ends_its_lists(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many({"_id": n} for n in range(100))
    cursor = coll.find()
    assert next(cursor) == {"_id": 0}
    cursor.close()
    assert list(cursor) == cursor.to_list() == cursor.to_list(3) == []
    with pytest.raises(ResourceLimitExceeded):
        coll.find(timeout=1e-9).to_list()
    # Its snapshot is released, because nobody has read from it for long.
    for taken in (1, 4):
        cursor = coll.find()
        for _ in range(taken):
            next(cursor)
        assert cursor._lease is not None
        cursor._lease.expired = "it is over"
        with pytest.raises(TransactionExpired, match="it is over"):
            next(cursor)


@pytest.mark.parametrize("own", [False, True], ids=["alone", "in a transaction"])
@pytest.mark.parametrize("taken", [1, 4])
def test_a_cluster_that_is_closed_meanwhile(
    cluster: senorita.Cluster, taken: int, own: bool
) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many({"_id": n} for n in range(100))
    ended = coll.find()
    next(ended)
    ended.close()
    cursor = (cluster.transaction()["db"]["c"] if own else coll).find()
    for _ in range(taken):  # up to the middle of a list, or to its end
        next(cursor)
    assert (cursor._lease is None) == own
    cluster.close()
    with pytest.raises(InvalidOperation, match="closed"):
        next(cursor)
    assert list(ended) == []


def test_a_cursor_that_is_read_stays_open(cluster: senorita.Cluster) -> None:
    """Each record that is taken from a list shows that it is in use."""
    coll = cluster["db"]["c"]
    coll.insert_many({"_id": n} for n in range(100))
    cursors = coll.find(), coll.find(), coll.find()
    groups = cursors[2]._in_lists(4)
    reads: list[Callable[[], Any]] = [
        lambda: next(cursors[0]),
        lambda: cursors[1].to_list(1),
        lambda: next(groups),
    ]
    for cursor, read in zip(cursors, reads, strict=True):
        read()
        lease = cursor._lease
        assert lease is not None
        for _ in range(3 if cursor is cursors[2] else 30):
            lease.read = False
            read()
            assert lease.read


@pytest.mark.parametrize("begin", [1, 4, 5])
def test_the_time_between_lists_is_the_reader_s(cluster: senorita.Cluster, begin: int) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many({"_id": n} for n in range(100))
    for take in (lambda c: [next(c) for _ in range(begin)], lambda c: c.to_list(begin)):
        cursor = coll.find(timeout=5)
        found = take(cursor)
        deadline = cursor._budget.deadline
        cursor._paused -= 60  # nobody has asked for the next one for a minute
        assert found + cursor.to_list() == [{"_id": n} for n in range(100)]
        assert 60 <= cursor._budget.deadline - deadline < 90


def test_errors_come_before_the_first_list(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    assert coll.find().to_list() == coll.find().to_list(3) == list(coll.find()) == []
    coll.insert_many({"_id": n} for n in range(10))
    with pytest.raises(ValidationError, match="hint"):
        coll.find(hint="nothing").to_list()
    with pytest.raises(ValidationError):
        coll.find().to_list(0)


@pytest.mark.parametrize("seed", range(6))
def test_lists_have_the_same_records(
    cluster: senorita.Cluster, seed: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    rng = random.Random(seed)
    cluster._maintenance.stop()  # expired records stay
    if seed % 2:
        monkeypatch.setattr(_planner, "_LOOKS", 50)
    coll = cluster["db"]["c"]
    coll.insert_many(records(rng, 1800))
    lists = 0
    real = _planner.whole_lists

    def noted(*args: Any) -> Any:
        nonlocal lists
        lists += 1
        return real(*args)

    monkeypatch.setattr("senorita._client.cursor.whole_lists", noted)

    def compare(coll: Any) -> None:
        options: dict[str, Any] = {"sort": rng.choice(SORTS)}
        options["skip"] = rng.choice([0, 0, 0, 3, 70, 1500])
        options["limit"] = rng.choice([0, 0, 1, 5, 64, 65, 900])
        asked = rng.choice(FILTERS), rng.choice(PROJECTIONS)
        ordered = options["sort"] is not None
        if ordered and rng.random() < 0.3:  # a later page
            page = coll.find(asked[0], sort=options["sort"], limit=rng.choice([1, 300]))
            page.to_list()
            options["after"] = page.last_token

        def cursor() -> Cursor:
            cluster._plans.clear()  # a plan that took long is not used again
            made: Cursor = coll.find(*asked, **options)
            return made

        usual = cursor()
        want, keys = [], []
        for doc in usual._resume():
            assert usual._last is not None
            want.append(doc)
            keys.append(usual._last[0])
        where = (seed, asked, options)
        whole = cursor()
        assert whole.to_list() == want, where

        def again() -> Iterator[Any]:
            for read in (lambda cursor: list(cursor._resume()), Cursor.to_list):
                read(some := cursor())
                yield work_for(some)

        if work_for(whole) != work_for(usual):
            unhurried(lambda: same_work(again()))
        assert whole.to_list() == [], where
        if ordered:
            assert whole.last_token == usual.last_token, where
        assert list(cursor()) == want, where
        # Some of them, then others, then the rest.
        parts, got = cursor(), []
        for _ in range(4):
            how, some = rng.randrange(4), rng.choice([1, 2, 7, 100])
            if how == 0:
                got += parts.to_list(some)
            elif how == 1:
                got += [doc for doc in [next(parts, None)] if doc is not None]
            elif how == 2:
                for number, doc in enumerate(parts, 1):
                    got.append(doc)
                    if number == some:
                        break
            assert got == want[: len(got)], where
            if ordered and got:
                assert parts._last is not None
                assert parts._last[0] == keys[len(got) - 1], where
        assert got + parts.to_list() == want, where
        if not ordered:
            with pytest.raises(InvalidOperation, match="order"):
                _ = parts.last_token

    for step in range(6):
        for _ in range(12):
            compare(coll)
        with cluster.transaction() as txn:
            mine = txn["db"]["c"]
            compare(mine)
            mine.delete_many({"n": trusted({"$lt": rng.randrange(60)})})
            mine.insert_many({"_id": f"{step} {n}", "a": 1, "n": n * 9} for n in range(100))
            for _ in range(4):
                compare(mine)
            if step % 2:
                txn.rollback()
        if step < len(INDEXES):
            coll.create_index(INDEXES[step])
        if step == 4:
            coll.create_index("t", expire_after="1h")
    assert lists > 40
