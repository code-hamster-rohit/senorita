"""The plan cache and the work of each call (M6 design, step 4). A query that
comes from the cache must answer, fail and explain itself exactly as one
compiled anew."""

from __future__ import annotations

import datetime as dt
import enum
import gc
import re
import uuid
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import F, InvalidOperation, ValidationError, literal, trusted
from senorita._query import compile_filter, filter_key, shape

UTC = dt.UTC
NOW = dt.datetime.now(UTC)
PLUS_2 = dt.timezone(dt.timedelta(hours=2))


class Status(enum.StrEnum):
    OPEN = "open"


# --- the key ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [
        {"a": 1, "b": "x", "c": [1, 2.5], "d": None},
        {"t": dt.datetime(2020, 1, 1, tzinfo=UTC), "n": dt.datetime(2020, 1, 1), "d": NOW.date()},
        {"a": trusted({"$gt": 5, "$in": [1, 2]}), "$or": [{"b": 1}, {"c": b"x"}]},
        {"s": Status.OPEN, "r": re.compile("a.c", re.I), "u": uuid.UUID(int=3)},
        {"a": literal("$x"), "b": trusted({"$not": trusted({"$gt": 1})})},
        ((F.a > 1) & (F.b == "x")).spec,
        ((F.a > 1.5) & (F.b <= NOW) & F.c.in_([1, 2.5]) & (F.d == [1, "x"])).spec,
    ],
)
def test_the_same_filter_has_the_same_key(spec: dict[str, Any]) -> None:
    key = filter_key(spec)
    assert key is not None and key == filter_key(dict(spec))
    hash(key)


@pytest.mark.parametrize(
    ("one", "other"),
    [
        ({"a": 1}, {"a": 1.0}),
        ({"a": 1}, {"a": True}),
        ({"a": "1"}, {"a": b"1"}),
        ({"a": 1, "b": 2}, {"b": 2, "a": 1}),
        ({"a": trusted({"$gt": 1})}, {"a": {"$gt": 1}}),
        ({"a": literal("x")}, {"a": "x"}),
        ({"a": literal(1)}, {"a": literal(1.0)}),
        ({"a": literal([1, 2])}, {"a": literal((1, 2))}),
        ({"a": [1, 2]}, {"a": (1, 2)}),
        ({"a": Status.OPEN}, {"a": "open"}),
        ({"a": dt.date(2020, 1, 1)}, {"a": dt.datetime(2020, 1, 1)}),
        ({"a": dt.datetime(2020, 1, 1)}, {"a": dt.datetime(2020, 1, 1, tzinfo=UTC)}),
        ({"a": re.compile("x")}, {"a": re.compile("x", re.I)}),
        ({"$and": [{"a": 1}]}, {"$or": [{"a": 1}]}),
    ],
)
def test_different_filters_have_different_keys(one: dict[str, Any], other: dict[str, Any]) -> None:
    assert filter_key(one) is not None and filter_key(other) is not None
    assert filter_key(one) != filter_key(other)


@pytest.mark.parametrize(
    "spec",
    [
        {"a": 0.0},  # equal to -0.0, which is shown otherwise
        {"a": -0.0},
        {"a": float("nan")},
        {"a": Decimal("1.0")},  # equal to Decimal("1")
        {"a": dt.datetime(2020, 1, 1, tzinfo=PLUS_2)},
        # == UTC, but shown otherwise. (timezone(timedelta(0)) is UTC itself.)
        {"a": dt.datetime(2020, 1, 1, tzinfo=dt.timezone(dt.timedelta(0), "GMT"))},
        {"a": dt.datetime(2020, 1, 1, fold=1)},
        {"a": {"x": 1}},  # a dict compared whole: the cache would keep the caller's dict
        {"a": trusted({"$in": [{"x": 1}]})},
        {"a": literal(-0.0)},
        {"a": trusted({"$gt": literal(Decimal("1.0"))})},
        {"a": literal(dt.datetime(2020, 1, 1, tzinfo=PLUS_2))},
        {"a": literal({"x": 1})},
        {"a": object()},
        {1: "x"},
        {"a": trusted({"$in": list(range(1000))})},  # too long to be worth keeping
    ],
)
def test_filters_that_equality_does_not_pin_down_are_not_kept(spec: dict[Any, Any]) -> None:
    assert filter_key(spec) is None


def test_deep_filters_are_not_kept() -> None:
    spec: dict[str, Any] = {"a": 1}
    for _ in range(150):
        spec = {"$and": [spec]}
    assert filter_key(spec) is None


# --- on a cluster -------------------------------------------------------------------------

VALUES: list[Any] = [
    0,
    0.0,
    -0.0,
    1,
    1.0,
    True,
    False,
    "1",
    b"1",
    None,
    Decimal("1"),
    Decimal("1.0"),
    float("nan"),
    float("inf"),
    dt.datetime(2020, 1, 1, 12, tzinfo=UTC),
    dt.datetime(2020, 1, 1, 14, tzinfo=PLUS_2),  # the same moment
    dt.date(2020, 1, 1),
    [1, 2],
    {"x": 1},
    uuid.UUID(int=1),
]


def test_kept_queries_answer_as_new_ones(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    docs = [{"_id": i, "v": v} for i, v in enumerate(VALUES)]
    coll.insert_many(docs)
    coll.create_index("v")
    # Each filter runs twice, the second time from the cache, and filters on
    # values that are equal but not the same follow one another.
    for value in VALUES:
        for spec in (
            {"v": value},
            {"v": trusted({"$gte": value})},
            {"v": trusted({"$in": [value, "other"]})},
            {"v": trusted({"$ne": value})},
        ):
            pred = compile_filter(spec)
            want = sorted(d["_id"] for d in docs if pred(d))
            for _ in range(2):
                assert sorted(d["_id"] for d in coll.find(spec)) == want, spec
                assert coll.count(spec) == len(want)
                found = coll.find_one(spec)
                assert (found["_id"] if found else None) in (want or [None])


def test_plans_follow_the_indexes(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i, "k": i % 10} for i in range(100)])
    query = {"k": 3}
    want = list(range(3, 100, 10))
    assert coll.find(query).explain().plan == "COLLSCAN"
    name = coll.create_index("k")
    assert coll.find(query).explain().plan == "IXSCAN"
    assert sorted(d["_id"] for d in coll.find(query)) == want
    assert coll.find_one(query, sort="_id") == {"_id": 3, "k": 3}
    coll.drop_index(name)
    assert coll.find(query).explain().plan == "COLLSCAN"
    assert sorted(d["_id"] for d in coll.find(query)) == want
    coll.drop()  # and made again: a new tree
    coll.insert_one({"_id": "new", "k": 3})
    assert coll.find_one(query) == {"_id": "new", "k": 3}
    assert coll.update_one(query, {"$set": {"k": 4}}).modified_count == 1
    assert coll.find_one(query) is None


@pytest.mark.sync_only
def test_long_texts_are_not_kept(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "a": "x" * 9000, "b": 2})
    kept, projections = cluster._plans._entries, shape._compiled
    for text, more in (("x" * 9000, 0), ("x" * 100, 1)):
        for spec in ({"a": text}, {"a": trusted({"$in": [text, text + "y"]})}):
            before = len(kept)
            assert (coll.find_one(spec) is None) is bool(more)
            assert len(kept) == before + more
        projections.clear()
        assert coll.find_one({"_id": 1}, ["b", text]) == {"_id": 1, "b": 2}
        assert len(projections) == more


def test_a_filter_changed_after_use_is_a_new_query(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": 1, "a": 1}, {"_id": 2, "a": 2}])
    spec: dict[str, Any] = {"a": 1}
    assert coll.find_one(spec) == {"_id": 1, "a": 1}
    spec["a"] = 2
    assert coll.find_one(spec) == {"_id": 2, "a": 2}
    spec["b"] = 1
    assert coll.find_one(spec) is None
    values = [1]
    assert [d["_id"] for d in coll.find({"a": trusted({"$in": values})})] == [1]
    values.append(2)
    assert sorted(d["_id"] for d in coll.find({"a": trusted({"$in": values})})) == [1, 2]


def test_invalid_filters_fail_every_time(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "a": 1})
    for _ in range(2):
        with pytest.raises(ValidationError, match="refused in a plain dict"):
            coll.find_one({"a": {"$gt": 0}})
        with pytest.raises(ValidationError, match="unknown operator"):
            list(coll.find({"a": trusted({"$nope": 1})}))
        with pytest.raises(ValidationError, match="does not name an index"):
            list(coll.find({"a": 1}).hint("missing"))


def test_explain_reports_are_copies(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("a")
    coll.insert_many([{"_id": i, "a": i} for i in range(5)])
    first = coll.find({"a": 1}).explain()
    first.bounds["a"]["eq"].append(99)
    first.candidates.clear()
    again = coll.find({"a": 1}).explain()
    assert again.bounds == {"a": {"eq": [1]}}
    assert again.candidates and again.winning_index == "a_1"


def test_find_one_is_find_limit_one(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("k")
    coll.insert_many([{"_id": i, "k": i % 7, "s": str(i)} for i in range(50)])
    cases: list[tuple[Any, Any, Any]] = [
        ({}, None, None),
        (None, None, None),
        ({"k": 3}, None, None),
        ({"k": 3}, {"s": 1}, None),
        ({"k": 3}, None, [("_id", -1)]),
        ({"s": "7"}, ["k"], None),
        (F.k > 4, None, "s"),
        ({"k": 99}, None, None),
        ({"_id": 5}, {"k": 0}, "s"),  # with a sort: not the _id fast path
    ]
    for filter, projection, sort in cases:
        want = coll.find(filter, projection, sort=sort).limit(1).to_list()
        for _ in range(2):
            assert coll.find_one(filter, projection, sort=sort) == (want[0] if want else None)
    before = cluster.metrics()["operations"]["find"]["count"]
    coll.find_one({"k": 3})
    coll.find_one({"k": 3}, sort="s")
    assert cluster.metrics()["operations"]["find"]["count"] == before + 2
    with pytest.raises(ValidationError):
        coll.find_one({"k": 3}, {"a": 1, "b": 0})  # a projection that mixes
    with pytest.raises(ValidationError, match="timeout"):
        coll.find_one({"k": 3}, timeout="never")


def test_find_one_on_a_closed_cluster() -> None:
    cluster = senorita.open_cluster()
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "k": 1})
    cluster.close()
    with pytest.raises(InvalidOperation, match="closed"):
        coll.find_one({"k": 1})


def test_layout_changes_take_effect_at_once(cluster: senorita.Cluster) -> None:
    cluster._maintenance.stop()
    coll = cluster["db"]["c"]
    name = coll.create_index("seen")
    coll.insert_one({"_id": 1, "seen": NOW - dt.timedelta(hours=2)})
    earlier = {"seen": trusted({"$lt": NOW})}
    assert coll.find_one({"_id": 1}) is not None
    assert coll.find_one(earlier) is not None
    coll.set_expire_after(name, "1h")
    assert coll.find_one({"_id": 1}) is None
    assert coll.find_one(earlier) is None
    assert coll.count() == 0
    coll.set_expire_after(name, None)
    assert coll.find_one({"_id": 1}) is not None
    assert coll.find_one(earlier) is not None


def test_transactions_see_their_own_collections(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 0, "a": 1})
    assert coll.find_one({"a": 1}) == {"_id": 0, "a": 1}
    with cluster.transaction() as txn:
        new = txn["db"]["new"]
        new.insert_one({"_id": 1, "a": 1})
        assert new.find_one({"a": 1}) == {"_id": 1, "a": 1}
        assert cluster["db"]["new"].find_one({"a": 1}) is None
        assert new.update_one({"a": 1}, {"$set": {"a": 2}}).modified_count == 1
        assert txn["db"]["c"].find_one({"a": 1}) == {"_id": 0, "a": 1}
    assert cluster["db"]["new"].find_one({"a": 2}) == {"_id": 1, "a": 2}


@pytest.mark.sync_only
def test_operations_leave_no_reference_cycles(cluster: senorita.Cluster) -> None:
    """What only the cycle collector can free costs every query time: the
    bounds of a filter once left 19 objects a query (M6 design, step 4)."""
    cluster._maintenance.stop()
    coll = cluster["db"]["c"]
    coll.create_index("k")
    coll.insert_many([{"_id": i, "k": i % 5} for i in range(50)])
    operations = [
        lambda: coll.find_one({"_id": 3}),
        lambda: coll.find_one({"k": 2}),
        lambda: coll.find({"k": trusted({"$gte": 3})}).sort("k").limit(5).to_list(),
        lambda: coll.count({"k": 1}),
        lambda: coll.update_one({"_id": 3}, {"$inc": {"n": 1}}),
        lambda: coll.update_one({"k": 4}, {"$set": {"m": 1}}),
        lambda: coll.find_one_and_update({"k": 4}, {"$inc": {"n": 1}}),
        lambda: coll.insert_one({"k": 9}),
        lambda: coll.delete_one({"k": 9}),
    ]
    for operation in operations:
        operation()  # the caches fill
    gc.collect()
    gc.disable()
    try:
        for _ in range(20):
            for operation in operations:
                operation()
        left = gc.collect()
    finally:
        gc.enable()
    assert left == 0
